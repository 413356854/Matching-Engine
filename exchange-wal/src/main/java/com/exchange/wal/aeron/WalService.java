package com.exchange.wal.aeron;

import com.exchange.common.api.WalConsumedModel;
import com.exchange.common.api.WalConsumedQueryResult;
import com.exchange.common.rpc.AccountCommandBatchCodec;
import com.exchange.common.rpc.BatchLimits;
import com.exchange.common.rpc.AccountCommandCodec;
import com.exchange.common.rpc.FreezeAckBatchRecordCodec;
import com.exchange.common.rpc.FreezeBatchRecordCodec;
import com.exchange.common.rpc.OrderIngressCodec;
import com.exchange.common.rpc.OrderSlotBatchCodec;
import com.exchange.common.rpc.SettleBatchRecordCodec;
import com.exchange.common.rpc.SettleAckBatchRecordCodec;
import com.exchange.common.rpc.SlotWalEnvelope;
import com.exchange.common.routing.SlotRouter;
import com.exchange.common.trace.Trace;
import com.exchange.common.trace.TraceScope;
import com.exchange.transport.SlotStreamTopology;
import com.exchange.transport.aeron.AeronIdleStrategies;
import com.exchange.wal.MessageWalFiles;
import com.exchange.wal.MessageWalKind;
import com.exchange.wal.MessageWalWriter;
import com.exchange.wal.WalBatchPayload;
import com.exchange.wal.WalBatchPayloadPool;
import com.exchange.wal.WalBatchRecord;
import com.exchange.wal.WalFormat;
import com.exchange.wal.WalSlotRing;
import com.exchange.wal.consumed.WalConsumedCommit;
import com.exchange.wal.consumed.WalConsumedMsgType;
import com.exchange.wal.consumed.WalConsumedProgress;
import com.exchange.wal.consumed.WalConsumedStartup;
import com.exchange.wal.consumed.WalConsumedTracker;
import com.exchange.wal.consumed.WalOrderAppliedProgress;
import com.exchange.wal.metrics.QueueMetrics;
import com.exchange.wal.metrics.QueueMetricsRegistry;
import io.aeron.Aeron;
import io.aeron.ControlledFragmentAssembler;
import io.aeron.FragmentAssembler;
import io.aeron.Publication;
import io.aeron.Subscription;
import io.aeron.logbuffer.ControlledFragmentHandler;
import io.aeron.logbuffer.FragmentHandler;
import java.lang.System.Logger;
import java.lang.System.Logger.Level;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.LockSupport;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import org.agrona.concurrent.IdleStrategy;
import org.agrona.concurrent.UnsafeBuffer;

/**
 * WAL 模块的 Aeron 消息处理服务：消费 Order/Account 拆分后的 WAL 入口队列，分配序列号，
 * 写入 WAL 队列并由 Slot writer 落盘，同时按 Slot 分发到对应的 Order/Account 队列。
 *
 * <p>消息流：</p>
 * <pre>
 *   Gateway(新单/撤单)
 *        ──▶ Order Submit WAL 队列(3000) ──▶ [WalService] ──写入 order/&lt;slot&gt;/order-&lt;slot&gt;-wal-*.bin
 *                                                              ├──▶ newOrder：order-insert-slot-N（1000+N）
 *                                                              └──▶ cancelOrder：order-update-slot-N（1200+N）
 *   Account(冻结回执)
 *        ──▶ Order Freeze-Ack WAL 队列(3001) ──▶ [WalService]（优先消费）──写入同一 Order WAL
 *                                                              └──▶ order-update-slot-N（1200+N）
 *   Order(新单冻结)
 *        ──▶ Account Freeze WAL 队列(3100) ──▶ [WalService] ──写入 account/&lt;slot&gt;/account-&lt;slot&gt;-wal-*.bin
 *                                                              └──▶ Account Slot 队列 2000+slot
 *   Order(解冻/结算) + Admin(充值)
 *        ──▶ Account Settle WAL 队列(3101) ──▶ [WalService]（优先消费）──写入同一 Account WAL
 *                                                              └──▶ Account Slot 队列 2000+slot
 * </pre>
 *
 * <p>Order consumer 每轮先从 3001 poll 最多 {@value #ORDER_POLL_FRAGMENTS} 个 fragment，
 * 再从 3000 poll 最多 {@value #ORDER_POLL_FRAGMENTS} 个 fragment；两个入口 poll 前都先从
 * settle 水位原子占位 {@value #WATERMARK_RESERVE_RECORDS} 条，submit 入口还要同时从
 * freeze 水位原子占位 {@value #WATERMARK_RESERVE_RECORDS} 条，占位失败则跳过该入口本轮
 * 消费，拉取后按实际消费条数返还超占位（见下文 freeze aeron / settle aeron 水位）。
 * Account consumer 每轮先从 3101 poll 最多 {@value #POLL_FRAGMENTS} 个 fragment（该入口
 * 不受 freeze-ack 水位门控，消费的 Account 命令按条数净扣 freeze-ack 水位），再从
 * 3100 poll 最多 {@value #FREEZE_POLL_FRAGMENTS} 个 fragment；3100 poll 前先从
 * freeze-ack 水位原子占位 {@value #WATERMARK_RESERVE_RECORDS} 条，占位失败跳过该入口本轮
 * 消费，拉取后按实际消费的 Account 命令条数返还超占位（见下文 freeze-ack 水位）。
 * 优先队列为空时仍会继续判断并 poll 次优先队列，两者消费量按轮叠加。</p>
 *
 * <p><b>freeze-ack 水位平衡计数器（account 命令消费 ↔ Account Slot 处理）：</b>
 * {@link #freezeAckWatermark} 是 Order/Account 两条 WAL 消费线程共享的 {@link AtomicInteger}，
 * 初值 {@link #DEFAULT_FREEZE_ACK_WATERMARK}（2.5w 条记录），单位为 Account 命令条数。
 * wal-account-consumer 每轮先 poll account-settle-wal（该入口不受 freezeAckWatermark 门控，
 * 保证 settle 命令与 SBRC 回补记录持续可消费；消费的 Account 命令仍按条数从 freezeAckWatermark
 * 净扣，settle 批次记录等控制消息不计入），再 poll account-freeze-wal 前用
 * {@link AtomicInteger#addAndGet(int)} 原子占位
 * {@value #FREEZE_ACK_WATERMARK_RESERVE_RECORDS} 条：结果为负表示可用水位不足，立即加回
 * 占位并跳过该入口本轮消费；占位成功后拉取消息，再按实际消费的 Account 命令条数返还超占位
 * （freeze 批次记录等控制消息不计入）。Account Slot Worker 每处理完一个入站
 * {@link SlotWalEnvelope} 批次，无论是否产生 FREEZE_ACK 消息，都向 order-freeze-ack-wal
 * （3001）发一条 {@link com.exchange.common.rpc.FreezeAckBatchRecordCodec} 批次记录
 * （本批批次序列号 + 本批消费消息数）；wal-order-consumer 识别后按消费消息数原子加回
 * freeze-ack 水位且不路由到 Order Slot。FREEZE_ACK 消费本身不再修改该水位（原每消费一条
 * FREEZE_ACK +1 的逻辑已移除）。freezeAckWatermark 仅用于限制 account-freeze-wal 的
 * 在途冻结命令消费，为 Account 入口队列与 wal-account-consumer 预留空间。</p>
 *
 * <p>fragment 上限按“每轮最多消费 10 个 1000 条批次 ≈ 10,000 条记录”换算（与水位占位
 * 粒度 {@value #WATERMARK_RESERVE_RECORDS} 一致）：默认 aeron:ipc 的 maxPayload 为 1376 字节。
 * account-settle-wal（3101）承载 update 线程合批的 Release（29B）与 SETTLE_FILL（49B）；
 * account-freeze-wal（3100）只承载 insert 线程的 FREEZE（41B）。Account 入口用
 * ControlledFragmentAssembler + Subscription.controlledPoll 按“完整 Aeron 消息”计数：
 * 每条消息经 AccountCommandBatchCodec.MAX_RECORDS=1000 条命令上限约束（单条旧命令 1 条、
 * 控制记录 0 条），每个流每轮最多处理 POLL_MAX_BATCHES=10 条完整消息，第 10 条后
 * 返回 Action.BREAK 结束本轮 poll（位置已推进、消息不丢），单轮消费记录数严格 ≤
 * 10 × 1000 = 10,000（与水位占位粒度一致），不依赖 fragment 与批次大小的换算。
 * fragment 上限仅作单次调用保护且需容纳 10 个最大消息：3101 按 1000 条 SETTLE_FILL 批次
 * 53,010 字节 → 39 fragment × 10 = {@value #POLL_FRAGMENTS}；3100 按 1000 条 FREEZE 批次
 * 45,010 字节 → 33 fragment × 10 = {@value #FREEZE_POLL_FRAGMENTS}。Order 两条入口为单条
 * 消息流（每条 1 个 fragment），每轮最多 {@value #ORDER_POLL_FRAGMENTS} 个 fragment = 10
 * 批次 × 1000 条。</p>
 *
 * <p>计数口径：按解码后的 Account 命令条数计，不按 Aeron fragment 数计；3100 上的 FREEZE
 * 与 3101 上的 Release/SETTLE_FILL/DEPOSIT 等命令同样计入消费条数并随批次记录释放。</p>
 * order-freeze-ack-wal 上既有每条消息一条的 FREEZE_ACK，也有 Account Slot 产出的
 * freeze-ack 批次记录，二者通过魔数区分。</p>
 *
 * <p><b>freeze aeron 水位平衡计数器（order-submit newOrder ↔ account-freeze-wal）：</b>
 * {@link #freezeWatermark} 同样是 Order/Account 线程共享的 {@link AtomicInteger}，
 * 初值 {@link #DEFAULT_FREEZE_WATERMARK}（4w 条记录，按 order-insert-slot 队列内存
 * 测算并向下取整，见 {@code WatermarkCapacityTest}）。它保护 account-freeze-wal 侧的
 * 在途 newOrder：wal-order-consumer 每轮 poll order-submit-wal 前用
 * {@link AtomicInteger#addAndGet(int)} 原子占位 {@value #FREEZE_WATERMARK_RESERVE_RECORDS}
 * 条，占位失败（结果为负，立即加回占位）则本轮跳过 submit 消费；占位成功拉取消息后按
 * 实际消费的 newOrder 条数把超占位加回。Order insert 线程每个入站批次无论是否产生 FREEZE
 * 命令，都向 account-freeze-wal 发一条 {@link com.exchange.common.rpc.FreezeBatchRecordCodec}
 * freeze 批次记录（本批批次序列号 + 本批消费消息数）；wal-account-consumer 识别该记录
 * 后按消费消息数原子加回 freeze 水位且不路由到 Account Slot。原 3100 FREEZE 记录消费的
 * +1 已移除，统一由 freeze 批次记录回补。<b>为什么还需要它：</b>
 * 没有这层门控时，一旦 account-freeze-wal 的水位不足停止消费，order-slot-N-insert
 * 会卡在向满的 account-freeze-wal offer，order-insert-slot-N 随之填满，wal-order-consumer
 * 又卡在向 order-insert-slot-N offer，于是没人再消费 order-freeze-ack-wal 把 freezeAck 水位加回。
 * freeze 水位在消费 newOrder 前就把在途新单限制在 4w 条（小于 order-insert-slot
 * 与 account-freeze-wal 的内存容量换算值），冻结账单始终放得下，Order insert 不会卡在
 * offer 上，wal-order-consumer 也就能继续消费 freeze ack 回补两级水位。</p>
 *
 * <p><b>settle aeron 水位平衡计数器（freeze-ack / submit-cancel ↔ account-settle-wal）：</b>
 * {@link #settleWatermark} 是 Order/Account 两条 WAL 消费线程共享的 {@link AtomicInteger}，
 * 初值 {@link #DEFAULT_SETTLE_WATERMARK}（2.5w 条记录）。消费 order-freeze-ack-wal 的
 * FREEZE_ACK 与 order-submit-wal 的 cancelOrder 都会进入 Order update 线程并最终向
 * account-settle-wal 产出结算命令（freeze ack 撮合产生 settleFill；cancel 产生 release）。
 * 为避免这两类消费并发判断水位后叠加超批次占用，wal-order-consumer 每轮 poll 前先用
 * {@link AtomicInteger#addAndGet(int)} 原子占位
 * {@value #SETTLE_WATERMARK_RESERVE_RECORDS} 条：结果为负表示可用水位不足，立即加回占位并
 * 跳过本轮该入口的消费；占位成功后拉取消息，再按实际消费条数把超占位数加回（freeze-ack
 * 入口按消费的 FREEZE_ACK 条数、submit 入口按消费的 cancelOrder 条数，newOrder 由
 * freeze 水位约束、不占 settle 水位）。Order update 线程每个入站批次无论是否产生结算
 * 命令，都向 account-settle-wal 发一条 {@link SettleBatchRecordCodec} settle 批次记录
 * （本批批次序列号 + 本批消费消息数）；wal-account-consumer 识别该记录后按消费消息数
 * 原子加回 settle 水位且不路由到 Account Slot，settle 消息为空时只回补水位即可。</p>
 *
 * <p><b>重启回放的水位中性控制记录：</b>Order/Account 重启回放可能重新产出
 * {@link FreezeBatchRecordCodec}/{@link SettleBatchRecordCodec}/
 * {@link FreezeAckBatchRecordCodec}。这些产出使用 {@code consumedCount=0} 时，本服务只
 * 增加控制记录消费统计，不执行三个水位的 {@code addAndGet}；避免回放产出把重启前已经
 * 扣减或已经回补过的水位再次增加。普通业务批次仍必须携带真实消费消息数（≥1），不能
 * 使用 0。重启回放编排器的输出规范化见 {@code RestartReplayControlRecords}。</p>
 *
 * <p>Account Freeze/Settle WAL 入口既能接收 Order Slot 用 {@link AccountCommandBatchCodec}
 * 封装的命令批次，也兼容无批次头的旧单条命令。批次先解出原始单条
 * {@link AccountCommandCodec} 命令，再逐条执行下面的路由、按 Slot 聚批、取号和下发流程，
 * 下游 Account Slot 收到的仍是原有 {@link SlotWalEnvelope} 内的原始单条命令。</p>
 *
 * <p>每个 Order Slot 的 insert/update 两条流入队列共用该 Slot 的一个 {@link AtomicLong}
 * 批次序列号；Account 每个 Slot 一个。序列号按批次记录分配：一个批次只从该 Slot 取一个号，
 * 批内业务消息不再逐条分配序列号。把同一批次作为一条 {@link WalBatchRecord}
 * （sequence/recordCount/records/typeSource/slotSource）写进 WAL 文件，并随批次一起发给
 * 消费方（Order 用 {@link OrderSlotBatchCodec}，Account 用 {@link SlotWalEnvelope}），
 * 下游信封也只携带这一个批次 sequence。
 * WAL 文件每 1000 个批次记录滚动一个文件，文件名中的 from/to 即该文件覆盖的批次序列号区间。</p>
 *
 * <p>WAL Order consumer 每轮先从 Freeze-Ack WAL 最多取 {@value #ORDER_POLL_FRAGMENTS} 个 fragment，
 * 再从 Submit WAL 最多取 {@value #ORDER_POLL_FRAGMENTS} 个 fragment。每个 payload 只读取固定 29 字节
 * 轻量路由头（{@link OrderIngressCodec#type(byte[])} 与
 * {@link OrderIngressCodec#symbolId(byte[])}）识别类型和 symbolId，不在此处做全量 decode，
 * 随后按目标 Order Slot 放入两条累加列表：
 * Freeze-Ack 与 Submit 的 cancelOrder 进入 update 列表，Submit 的 newOrder 进入 insert 列表。
 * 任一列表达到 {@value OrderSlotBatchCodec#MAX_RECORDS} 条立即投送；未满批尾单采用自适应
 * 等待兜底：每提交一批按“批记录数/100 ms”计算下一批等待时长（上限
 * {@link #DEFAULT_ORDER_BATCH_MAX_WAIT_MILLIS}ms），本轮取不到消息时等待置 0 立即刷新尾单；
 * 关闭时强制刷新全部尾单。投送时只为
 * 本次列表从该 Slot 的共享序列号取一个批次 sequence，记录先作为一个 Ring 事件写进该 Slot 的
 * Disruptor RingBuffer（WAL 文件），再把同一列表编码为
 * {@link OrderSlotBatchCodec} 发往 {@code order-insert-slot-N} 或
 * {@code order-update-slot-N}。取号、Ring 发布、下游投放由同一 consumer 线程按同一顺序
 * 执行，因此 WAL 文件记录顺序与序列号及投递顺序一致。</p>
 *
 * <p>WAL Account consumer 每轮把已处理的完整输入批次按目标 Slot 聚到 pending（每批默认最多
 * {@link #DEFAULT_BATCH_RECORDS} 条），轮末把所有目标 Slot 的 pending 都 flush 为 WAL
 * 批次，再用<b>一条全局 commit 记录</b>一次提交本轮涉及的多个 Account Slot 边界，最后才把
 * {@link SlotWalEnvelope} 分发到下游 Account Slot 队列。每个 Slot 的 writer 线程只从自己的
 * Ring 中取批次记录，按 Ring 事件携带的
 * sequence/recordCount/records/typeSource/slotSource 调用
 * {@link MessageWalWriter#appendBatch(WalBatchRecord)} 把整个批次作为一个 WAL 文件帧落盘，
 * 并在待提交记录达到
 * {@link MessageWalWriter#FORCE_BATCH_RECORDS} 条或首条待提交记录等待达到
 * {@code wal.commit-interval-ms}（默认 10ms）时执行 flush + {@code force(false)}，不再向下游
 * 分发。默认 2 Order + 2 Account 共 4 个 Slot Ring 和 4 个 Slot writer 线程。</p>
 *
 * <p><b>全局提交：</b>不再按 Slot 写多份 {@code *.consumed}。所有 Order/Account 通道进度
 * 与全部 Account Slot 的 applied 水位（以及已分发水位）在 {@code <walRoot>/consumed.commit}
 * 单文件里以完整全局快照记录。Order 单 lane 批次、Account 多目标 Slot 扇出组、settle ack
 * 记录只把更新发布到 {@code wal-consumed-tracker} 的 Disruptor 队列，发布成功即返回，不等待
 * 写盘或 force；唯一 tracker 线程按入队顺序合并多个事件，立即更新可查询的内存状态并把
 * 完整快照追加到单文件（复用长期 FileChannel，不等待 force），再按
 * {@code wal.commit-interval-ms} / {@code wal.force-batch-records} 批量 {@code force(false)}。
 * `requestRestart` 先关闭上游消费并调用 `awaitProcessed` 排空异步队列，再返回稳定快照，
 * 因此重启恢复仍只读取已完成持久化的全量状态。
 * 另有 {@code wal-settle-ack-consumer} 线程订阅 {@code topology.orderSettleAckStream()}
 * （默认 3102），只把 {@code ORDER_CANCEL}/{@code ORDER_FREEZE_ACK} 确认与已提交状态一起
 * 写入全局 commit，不写 WAL、不路由下游。启动时先读最后一条完整 commit 记录，再按其中的
 * 每 Slot 边界截断 WAL 未提交尾部，最后才构造 writer；已提交边界内 WAL 缺失或不一致会
 * fail-fast，绝不回退 commit。详见
 * {@link com.exchange.wal.consumed.WalConsumedTracker}、
 * {@link com.exchange.wal.consumed.WalConsumedCommitLog} 与
 * {@link com.exchange.wal.consumed.WalConsumedStartup}。</p>
 *
 * <p>当前 order/account WAL 文件由本节点本地写入；后期对写入 WAL 文件作双节点部署防灾。</p>
 *
 * <p>本服务同时把入口队列、Slot 队列、writer 待提交批和 consumed 进度队列注册到
 * {@link QueueMetricsRegistry}，供各服务 {@code /queues} 与 admin 聚合监控接口读取；
 * {@code wal-<kind>-slot-N-ring} 由 {@link WalSlotRing} 在构造时自行注册。</p>
 */
public final class WalService implements AutoCloseable {

    private static final Logger LOG = System.getLogger(WalService.class.getName());

    /** 默认每个 WAL 文件容纳的批次记录数：1000。 */
    public static final int DEFAULT_BATCH_RECORDS_PER_FILE =
            (int) MessageWalFiles.DEFAULT_BATCH_RECORDS_PER_FILE;
    /** 兼容旧名称：现在语义为每个文件的批次记录数（1000）。 */
    public static final int DEFAULT_MESSAGES_PER_FILE = DEFAULT_BATCH_RECORDS_PER_FILE;
    /** 默认 WAL force 间隔（ms）：首条待提交记录等待达到该时间后触发 force。 */
    public static final long DEFAULT_COMMIT_INTERVAL_MILLIS = 10L;
    /** 默认每 Slot writer 触发 force 的待提交记录数阈值（与 MessageWalWriter 默认一致）。 */
    public static final int DEFAULT_FORCE_BATCH_RECORDS = MessageWalWriter.FORCE_BATCH_RECORDS;
    /** 默认每 Slot RingBuffer 容量（1024 个批次事件）；Disruptor 要求容量为 2 的幂。 */
    public static final int DEFAULT_RING_CAPACITY = 1_024;
    /** Account Slot 默认每个分发/Disruptor 批次的最大记录数（全流程统一每批记录数）。 */
    public static final int DEFAULT_BATCH_RECORDS = BatchLimits.BATCH_MAX_RECORDS;
    /** Account Slot 默认未满批记录的最长等待时间（ms），到期后按当前条数提交批次。 */
    public static final long DEFAULT_BATCH_MAX_WAIT_MILLIS = 1L;
    /**
     * Order insert/update 列表未满 1000 条时自适应等待的上限（ms）。正常负载下任一列表达到
     * {@value OrderSlotBatchCodec#MAX_RECORDS} 条立即投送；未满批时下一批等待时长按上一批
     * 记录数/100 ms 计算并以上限截断（默认 10ms），取不到消息时等待置 0 立即提交尾单。
     */
    public static final long DEFAULT_ORDER_BATCH_MAX_WAIT_MILLIS = 10L;

    /** Order WAL 自适应凑批等待时长：批记录数/100 ms，上限 maxWaitNanos；非正输入返回 0。 */
    static long adaptiveOrderBatchWaitNanos(int recordCount, long maxWaitNanos) {
        if (recordCount <= 0 || maxWaitNanos <= 0L) {
            return 0L;
        }
        long waitNanos = recordCount * 10_000L; // recordCount / 100 ms
        return Math.min(maxWaitNanos, waitNanos);
    }
    /** 上游消费闸门关闭（重启申请等待收口）时，消费线程的休眠间隔。 */
    private static final long UPSTREAM_PAUSED_POLL_NANOS = 1_000_000L;
    /** 重启申请等待 consumed tracker 处理完已发布事件的最长时间。 */
    private static final long RESTART_SNAPSHOT_DRAIN_TIMEOUT_MILLIS = 5_000L;
    /** 重启申请等待已分发批次全部写入 WAL 文件的最长时间。 */
    private static final long RESTART_WAL_PERSIST_TIMEOUT_MILLIS = 5_000L;

    /** 全流程统一参数引用：单轮 poll / 水位窗口的最大批次数。 */
    public static final int POLL_MAX_BATCHES = BatchLimits.POLL_MAX_BATCHES;
    /** 全流程统一参数引用：每个批次信封的最大记录数。 */
    public static final int BATCH_MAX_RECORDS = BatchLimits.BATCH_MAX_RECORDS;
    /**
     * Account 入口每轮每个流最多处理的完整批次消息数（含单条命令/控制记录消息）=
     * {@value #POLL_MAX_BATCHES} 条。单条 AccountCommandBatchCodec 消息最多
     * {@value #BATCH_MAX_RECORDS} 条命令，因此一轮消费记录数严格
     * {@code <= 10 × 1000 = 10,000}（与水位占位粒度一致）；第 10 条处理完返回
     * {@code ControlledFragmentHandler.Action.BREAK} 结束本轮 controlledPoll，消息不丢。
     */
    /**
     * account-settle-wal（3101）每轮 controlledPoll 的 fragment 保护上限：390 = 10 个最大
     * 批次 × 39 fragment。1000 条 SETTLE_FILL 批次 53,010 字节（49 字节/条）在默认
     * aeron:ipc 1,376 字节 maxPayload 下拆成 39 个 fragment；Release 批次更小（1000 条
     * 33,010 字节 → 24 fragment）。该上限只保证 10 条最大消息能被完整读到，记录数硬上限由
     * {@value #POLL_MAX_BATCHES} 条消息 × {@value #BATCH_MAX_RECORDS} 条/消息保证。
     */
    static final int POLL_FRAGMENTS = POLL_MAX_BATCHES * 39;
    /**
     * account-freeze-wal（3100）每轮 controlledPoll 的 fragment 保护上限：330 = 10 个最大
     * 批次 × 33 fragment。3100 只承载 insert 线程的 1000 条 FREEZE 批次（45,010 字节），
     * 在默认 aeron:ipc 的 1,376 字节 maxPayload 下拆成 33 个 fragment；记录数硬上限同样由
     * {@value #POLL_MAX_BATCHES} 条消息 × {@value #BATCH_MAX_RECORDS} 条/消息保证。
     */
    static final int FREEZE_POLL_FRAGMENTS = POLL_MAX_BATCHES * 33;
    /**
     * Order WAL 每轮从 freezeAckWal、submitWal 各自最多 poll 的 fragment 数：10,000 =
     * 10 批次 × 1000 条记录（入口为单条消息，每条消息 1 个 fragment），与水位占位粒度
     * {@value #WATERMARK_RESERVE_RECORDS} 对应。
     */
    static final int ORDER_POLL_FRAGMENTS = POLL_MAX_BATCHES * BATCH_MAX_RECORDS;
    /**
     * 水位平衡计数器默认值（记录数）：在途冻结账单 / 冻结回执的配额，默认 2.5w。
     * 8 MiB IPC term buffer 下 Aeron 发布窗口 = term/2 = 4,194,304B：
     * account-freeze-wal 可放 1000 条 FREEZE 批次 91 批 = 91,000 条；Account Slot 队列
     * 单槽（1000 条 FREEZE 的 SlotWalEnvelope 约 45,022B，Aeron frame 46,080B）同为 91 批 = 91,000 条。
     * 沿用旧参数 20w 占 account-freeze-wal 容量（72.8w）约 27.5% 的比例换算：
     * 91,000 × 27.5% ≈ 25,000，其余空间留给 settle。
     */
    public static final int DEFAULT_FREEZE_ACK_WATERMARK = 25_000;
    /**
     * freeze aeron 水位平衡计数器默认值（记录数）：在途 newOrder（已从 order-submit-wal
     * 消费、尚未由 Order insert 线程返回 freeze 批次记录）的配额。独立容量测算
     * （WatermarkCapacityTest）：8 MiB IPC term buffer 下 Aeron 发布窗口为 term/2 =
     * 4,194,304B（aeron.ipc.term.buffer.length=8m 时，默认
     * ipcPublicationTermWindowLength=0 → producerWindowLength = termLength/2）。
     * <pre>
     * order-insert-slot 队列 4,194,304B / 1000 条 newOrder 批次 89,088B = 47 批 = 47,000 条
     * account-freeze-wal 队列 4,194,304B / 1000 条 FREEZE 批次 46,080B = 91 批 = 91,000 条
     * </pre>
     * 取两者较小值 47,000 后向下取整为 <b>4w</b>（40,000），给阈值与批次边界留余量。
     */
    public static final int DEFAULT_FREEZE_WATERMARK = 40_000;
    /**
     * 三个水位统一的占位粒度（记录数）：一次 poll 最多消费 10 个 1000 条批次 ≈ 10,000 条记录
     * （与各入口 fragment 上限一一对应），占位成功才消费、拉取后按实际消费条数返还超占位。
     */
    public static final int WATERMARK_RESERVE_RECORDS = POLL_MAX_BATCHES * BATCH_MAX_RECORDS;
    /**
     * 消费 order-submit-wal 前从 freeze 水位原子占位的记录数（等于
     * {@link #WATERMARK_RESERVE_RECORDS}）。占位失败跳过本轮 submit 消费；拉取后按实际
     * 消费的 newOrder 条数返还超占位。
     */
    public static final int FREEZE_WATERMARK_RESERVE_RECORDS = WATERMARK_RESERVE_RECORDS;
    /**
     * 消费 account-freeze-wal 前从 freeze-ack 水位原子占位的记录数（等于
     * {@link #WATERMARK_RESERVE_RECORDS}）。account-settle-wal 不门控、始终消费，但仍按实际
     * 消费的 Account 命令条数净扣该水位。占位失败跳过 account-freeze-wal 本轮消费；拉取后
     * 按实际消费的 Account 命令条数返还超占位，Account Slot 的 freeze-ack 批次记录回补。
     */
    public static final int FREEZE_ACK_WATERMARK_RESERVE_RECORDS = WATERMARK_RESERVE_RECORDS;
    /**
     * settle aeron 水位平衡计数器默认值（记录数，默认 2.5w）。wal-order-consumer 每轮消费
     * order-freeze-ack-wal / order-submit-wal 前原子占位 {@value #SETTLE_WATERMARK_RESERVE_RECORDS}
     * 条，按实际消费条数返还超占位；Order update 线程的 settle 批次记录回补消费消息数。
     */
    public static final int DEFAULT_SETTLE_WATERMARK = 25_000;
    /** 每次消费 freeze-ack / submit 前从 settle 水位原子占位的记录数（= {@value #WATERMARK_RESERVE_RECORDS}）。 */
    public static final int SETTLE_WATERMARK_RESERVE_RECORDS = WATERMARK_RESERVE_RECORDS;

    private final String channel;
    private final SlotStreamTopology topology;
    private final Publication[] orderInsertPublications;
    private final Publication[] orderUpdatePublications;
    private final Publication[] accountPublications;
    private final Subscription orderFreezeAckWalSubscription;
    private final Subscription orderSubmitWalSubscription;
    private final Subscription accountSettleWalSubscription;
    private final Subscription accountFreezeWalSubscription;
    /** Order update 线程发出的 settle ack 控制流（只更新 consumed，不写 WAL）。 */
    private final Subscription orderSettleAckSubscription;
    private final MessageWalWriter[] orderWriters;
    private final MessageWalWriter[] accountWriters;
    private final WalSlotRing[] orderRings;
    private final WalSlotRing[] accountRings;
    private final WalSlotWorker[] orderSlotWorkers;
    private final WalSlotWorker[] accountSlotWorkers;
    private final AtomicLong[] orderSequences;
    private final AtomicLong[] accountSequences;
    /**
     * 系统订单号自增生成器（仅 wal-order-consumer 单线程取号）：Gateway 以 0 占位，
     * WAL 在写盘/分发前把 NEW_ORDER 固定偏移处的 orderId 原地设为该序列的下一个值。
     * 启动时以已提交 WAL 前缀中最大 orderId 初始化，与各 Slot 批次序列号同源持久化。
     */
    private final AtomicLong orderIdSequence;
    private final AtomicInteger freezeAckWatermark;
    private final AtomicInteger freezeWatermark;
    private final AtomicInteger settleWatermark;
    private final OrderWalConsumerStats orderStats;
    private final AccountWalConsumerStats accountStats;
    /** 唯一一份全局已提交进度 + applied 状态，以及 consumed.commit 写入器。 */
    private final WalConsumedTracker consumedTracker;
    private final QueueConsumer orderConsumer;
    private final QueueConsumer accountConsumer;
    private final Thread orderThread;
    private final Thread accountThread;
    private final Thread settleAckThread;
    private final AtomicLong settleAckMessages = new AtomicLong();
    private final AtomicLong settleAckEntries = new AtomicLong();
    private final AtomicLong settleAckErrors = new AtomicLong();
    /**
     * 上游消息消费闸门。首次启动完成前 running 默认 false；启动完成后打开。
     * 重启申请持写锁关闸，等待已进入的消费轮次结束并取稳定快照；消费线程持读锁
     * 执行一轮 poll/handle/flush，因此不会在申请返回后继续推进 consumed。
     */
    private final ReentrantReadWriteLock upstreamMessageGate =
            new ReentrantReadWriteLock(true);
    /** 已申请但尚未收到重启完成通知的模型 Slot；只在上游写锁内访问。 */
    private final Set<RestartTarget> pendingRestarts = new HashSet<>();
    /** 上游消息消费是否开启（默认 false，WAL 初始化完成后才置 true）。 */
    private volatile boolean upstreamMessagesRunning;
    /** WAL 启动初始化是否已完成；只在上游写锁内访问。 */
    private boolean upstreamMessagesInitialized;
    private volatile boolean running = true;

    private WalService(
            String channel,
            SlotStreamTopology topology,
            Publication[] orderInsertPublications,
            Publication[] orderUpdatePublications,
            Publication[] accountPublications,
            Subscription orderFreezeAckWalSubscription,
            Subscription orderSubmitWalSubscription,
            Subscription accountSettleWalSubscription,
            Subscription accountFreezeWalSubscription,
            Subscription orderSettleAckSubscription,
            MessageWalWriter[] orderWriters,
            MessageWalWriter[] accountWriters,
            WalConsumedTracker consumedTracker,
            long commitIntervalMillis,
            int ringCapacity,
            int batchRecords,
            long batchMaxWaitMillis,
            long orderBatchMaxWaitMillis,
            int freezeAckWatermark,
            int freezeWatermark,
            int settleWatermark,
            long recoveredMaxOrderId) {
        this.channel = channel;
        this.topology = topology;
        this.orderInsertPublications = orderInsertPublications;
        this.orderUpdatePublications = orderUpdatePublications;
        this.accountPublications = accountPublications;
        this.orderFreezeAckWalSubscription = orderFreezeAckWalSubscription;
        this.orderSubmitWalSubscription = orderSubmitWalSubscription;
        this.accountSettleWalSubscription = accountSettleWalSubscription;
        this.accountFreezeWalSubscription = accountFreezeWalSubscription;
        this.orderSettleAckSubscription = orderSettleAckSubscription;
        this.orderWriters = orderWriters;
        this.accountWriters = accountWriters;
        this.consumedTracker = consumedTracker;
        long commitIntervalNanos = Math.max(0L, commitIntervalMillis) * 1_000_000L;
        long batchMaxWaitNanos = Math.max(0L, batchMaxWaitMillis) * 1_000_000L;
        long orderBatchMaxWaitNanos =
                Math.max(0L, orderBatchMaxWaitMillis) * 1_000_000L;
        int orderSlots = topology.orderSlotCount();
        int accountSlots = topology.accountSlotCount();
        if (recoveredMaxOrderId < 0L) {
            throw new IllegalArgumentException(
                    "recoveredMaxOrderId must be >= 0: " + recoveredMaxOrderId);
        }
        this.orderIdSequence = new AtomicLong(recoveredMaxOrderId);
        this.orderSequences = new AtomicLong[orderSlots];
        for (int slot = 0; slot < orderSlots; slot++) {
            this.orderSequences[slot] = new AtomicLong(orderWriters[slot].lastSequence());
        }
        this.accountSequences = new AtomicLong[accountSlots];
        for (int slot = 0; slot < accountSlots; slot++) {
            this.accountSequences[slot] = new AtomicLong(accountWriters[slot].lastSequence());
        }
        this.freezeAckWatermark = new AtomicInteger(freezeAckWatermark);
        this.freezeWatermark = new AtomicInteger(freezeWatermark);
        this.settleWatermark = new AtomicInteger(settleWatermark);
        this.orderRings = new WalSlotRing[orderSlots];
        for (int slot = 0; slot < orderSlots; slot++) {
            this.orderRings[slot] = new WalSlotRing(
                    "wal-order-slot-" + slot + "-ring", ringCapacity);
        }
        this.accountRings = new WalSlotRing[accountSlots];
        for (int slot = 0; slot < accountSlots; slot++) {
            this.accountRings[slot] = new WalSlotRing(
                    "wal-account-slot-" + slot + "-ring", ringCapacity);
        }
        this.orderSlotWorkers = new WalSlotWorker[orderSlots];
        for (int slot = 0; slot < orderSlots; slot++) {
            this.orderSlotWorkers[slot] = new WalSlotWorker(
                    MessageWalKind.ORDER, slot, orderRings[slot], orderWriters[slot],
                    commitIntervalNanos);
        }
        this.accountSlotWorkers = new WalSlotWorker[accountSlots];
        for (int slot = 0; slot < accountSlots; slot++) {
            this.accountSlotWorkers[slot] = new WalSlotWorker(
                    MessageWalKind.ACCOUNT, slot, accountRings[slot], accountWriters[slot],
                    commitIntervalNanos);
        }
        this.orderStats = new OrderWalConsumerStats();
        this.accountStats = new AccountWalConsumerStats();
        this.orderConsumer = new QueueConsumer(
                MessageWalKind.ORDER,
                orderFreezeAckWalSubscription, orderSubmitWalSubscription,
                orderRings, orderInsertPublications, orderUpdatePublications, null,
                orderSequences, batchRecords, batchMaxWaitNanos, orderBatchMaxWaitNanos,
                orderStats, null, consumedTracker);
        this.accountConsumer = new QueueConsumer(
                MessageWalKind.ACCOUNT,
                accountSettleWalSubscription, accountFreezeWalSubscription,
                accountRings, null, null, accountPublications,
                accountSequences, batchRecords, batchMaxWaitNanos, orderBatchMaxWaitNanos,
                null, accountStats, consumedTracker);
        this.orderThread = new Thread(orderConsumer, "wal-order-consumer");
        this.accountThread = new Thread(accountConsumer, "wal-account-consumer");
        this.settleAckThread = new Thread(this::runSettleAckConsumer, "wal-settle-ack-consumer");
        this.orderThread.setDaemon(true);
        this.accountThread.setDaemon(true);
        this.settleAckThread.setDaemon(true);
    }

    /**
     * 启动 WAL 服务（使用已有 Aeron 客户端连接，不关闭调用方的 Aerona）。
     *
     * @param walRoot WAL 根目录（其下生成 {@code order/} 与 {@code account/}）
     */
    public static WalService start(
            Aeron aeron, String channel, SlotStreamTopology topology, Path walRoot) {
        return start(aeron, channel, topology, walRoot,
                DEFAULT_MESSAGES_PER_FILE, DEFAULT_COMMIT_INTERVAL_MILLIS);
    }

    public static WalService start(
            Aeron aeron, String channel, SlotStreamTopology topology, Path walRoot,
            int batchRecordsPerFile) {
        return start(aeron, channel, topology, walRoot,
                batchRecordsPerFile, DEFAULT_COMMIT_INTERVAL_MILLIS);
    }

    public static WalService start(
            Aeron aeron, String channel, SlotStreamTopology topology, Path walRoot,
            int batchRecordsPerFile, long commitIntervalMillis) {
        return start(aeron, channel, topology, walRoot,
                batchRecordsPerFile, commitIntervalMillis, DEFAULT_RING_CAPACITY);
    }

    public static WalService start(
            Aeron aeron, String channel, SlotStreamTopology topology, Path walRoot,
            int batchRecordsPerFile, long commitIntervalMillis, int ringCapacity) {
        return start(aeron, channel, topology, walRoot, batchRecordsPerFile, commitIntervalMillis,
                ringCapacity, DEFAULT_BATCH_RECORDS, DEFAULT_BATCH_MAX_WAIT_MILLIS);
    }

    public static WalService start(
            Aeron aeron, String channel, SlotStreamTopology topology, Path walRoot,
            int batchRecordsPerFile, long commitIntervalMillis, int ringCapacity,
            int batchRecords, long batchMaxWaitMillis) {
        return start(aeron, channel, topology, walRoot,
                batchRecordsPerFile, commitIntervalMillis, ringCapacity,
                batchRecords, batchMaxWaitMillis, DEFAULT_ORDER_BATCH_MAX_WAIT_MILLIS);
    }

    /**
     * 指定 Account 与 Order 各自的未满批兜底等待上限。Order 的 insert/update 列表均以
     * {@value OrderSlotBatchCodec#MAX_RECORDS} 条为满批阈值；达到阈值立即投送，未满批尾批
     * 按上一批记录数/100 ms 自适应等待（上限 {@code orderBatchMaxWaitMillis}），无消息时
     * 等待置 0 立即刷新。
     */
    public static WalService start(
            Aeron aeron, String channel, SlotStreamTopology topology, Path walRoot,
            int batchRecordsPerFile, long commitIntervalMillis, int ringCapacity,
            int batchRecords, long batchMaxWaitMillis, long orderBatchMaxWaitMillis) {
        return start(aeron, channel, topology, walRoot,
                batchRecordsPerFile, commitIntervalMillis, ringCapacity,
                batchRecords, batchMaxWaitMillis, orderBatchMaxWaitMillis,
                DEFAULT_FREEZE_ACK_WATERMARK, DEFAULT_FREEZE_WATERMARK);
    }

    /**
     * 指定水位平衡计数器初值（记录数）。默认 {@link #DEFAULT_FREEZE_ACK_WATERMARK}
     * （2.5w 条）；测试可传小值以快速覆盖“水位 &lt; 10000 停 poll”的行为。
     */
    public static WalService start(
            Aeron aeron, String channel, SlotStreamTopology topology, Path walRoot,
            int batchRecordsPerFile, long commitIntervalMillis, int ringCapacity,
            int batchRecords, long batchMaxWaitMillis, long orderBatchMaxWaitMillis,
            int freezeAckWatermark) {
        return start(aeron, channel, topology, walRoot,
                batchRecordsPerFile, commitIntervalMillis, ringCapacity,
                batchRecords, batchMaxWaitMillis, orderBatchMaxWaitMillis,
                freezeAckWatermark, DEFAULT_FREEZE_WATERMARK);
    }

    /**
     * 指定两个水位平衡计数器初值（记录数）：freezeAckWatermark 为 account-freeze-wal 的
     * 在途配额（旧 freeze 水位逻辑不变），freezeWatermark 为 freeze aeron 水位（order-submit
     * newOrder 在途占位配额）；settle 水位使用默认 {@link #DEFAULT_SETTLE_WATERMARK}。
     */
    public static WalService start(
            Aeron aeron, String channel, SlotStreamTopology topology, Path walRoot,
            int batchRecordsPerFile, long commitIntervalMillis, int ringCapacity,
            int batchRecords, long batchMaxWaitMillis, long orderBatchMaxWaitMillis,
            int freezeAckWatermark, int freezeWatermark) {
        return start(aeron, channel, topology, walRoot,
                batchRecordsPerFile, commitIntervalMillis, ringCapacity,
                batchRecords, batchMaxWaitMillis, orderBatchMaxWaitMillis,
                freezeAckWatermark, freezeWatermark,
                DEFAULT_SETTLE_WATERMARK, DEFAULT_FORCE_BATCH_RECORDS);
    }

    /**
     * 指定每 Slot writer 的 force 批记录数阈值（同时受 {@code commitIntervalMillis} 约束）；
     * settle 水位使用默认 {@link #DEFAULT_SETTLE_WATERMARK}。
     */
    public static WalService start(
            Aeron aeron, String channel, SlotStreamTopology topology, Path walRoot,
            int batchRecordsPerFile, long commitIntervalMillis, int ringCapacity,
            int batchRecords, long batchMaxWaitMillis, long orderBatchMaxWaitMillis,
            int freezeAckWatermark, int freezeWatermark, int forceBatchRecords) {
        return start(aeron, channel, topology, walRoot,
                batchRecordsPerFile, commitIntervalMillis, ringCapacity,
                batchRecords, batchMaxWaitMillis, orderBatchMaxWaitMillis,
                freezeAckWatermark, freezeWatermark,
                DEFAULT_SETTLE_WATERMARK, forceBatchRecords);
    }

    /**
     * 指定三个水位平衡计数器初值与每 Slot writer 的 force 批记录数阈值：
     * freezeAckWatermark（account-freeze-wal ↔ freeze-ack 在途配额）、freezeWatermark
     * （freeze aeron 水位：submit newOrder 占位、insert 线程 freeze 批次记录回补）、
     * settleWatermark（settle aeron 水位：freeze-ack / submit-cancel 占位、update 线程
     * settle 批次记录回补）。
     */
    public static WalService start(
            Aeron aeron, String channel, SlotStreamTopology topology, Path walRoot,
            int batchRecordsPerFile, long commitIntervalMillis, int ringCapacity,
            int batchRecords, long batchMaxWaitMillis, long orderBatchMaxWaitMillis,
            int freezeAckWatermark, int freezeWatermark, int settleWatermark,
            int forceBatchRecords) {
        if (aeron == null) {
            throw new IllegalArgumentException("aeron must not be null");
        }
        if (channel == null || channel.isBlank()) {
            throw new IllegalArgumentException("channel must not be blank");
        }
        if (topology == null) {
            throw new IllegalArgumentException("topology must not be null");
        }
        if (walRoot == null) {
            throw new IllegalArgumentException("walRoot must not be null");
        }
        if (ringCapacity < 2 || (ringCapacity & (ringCapacity - 1)) != 0) {
            throw new IllegalArgumentException(
                    "ringCapacity must be a power of 2 and >= 2: " + ringCapacity);
        }
        if (batchRecords < 1) {
            throw new IllegalArgumentException(
                    "batchRecords must be >= 1: " + batchRecords);
        }
        if (batchMaxWaitMillis < 0L) {
            throw new IllegalArgumentException(
                    "batchMaxWaitMillis must be >= 0: " + batchMaxWaitMillis);
        }
        if (orderBatchMaxWaitMillis < 0L) {
            throw new IllegalArgumentException(
                    "orderBatchMaxWaitMillis must be >= 0: " + orderBatchMaxWaitMillis);
        }
        if (freezeAckWatermark < 0) {
            throw new IllegalArgumentException(
                    "freezeAckWatermark must be >= 0: " + freezeAckWatermark);
        }
        if (freezeWatermark < 0) {
            throw new IllegalArgumentException(
                    "freezeWatermark must be >= 0: " + freezeWatermark);
        }
        if (settleWatermark < 0) {
            throw new IllegalArgumentException(
                    "settleWatermark must be >= 0: " + settleWatermark);
        }
        if (forceBatchRecords < 1) {
            throw new IllegalArgumentException(
                    "forceBatchRecords must be >= 1: " + forceBatchRecords);
        }
        int orderSlots = topology.orderSlotCount();
        int accountSlots = topology.accountSlotCount();
        MessageWalWriter[] orderWriters = new MessageWalWriter[orderSlots];
        MessageWalWriter[] accountWriters = new MessageWalWriter[accountSlots];
        Publication[] orderInsertPublications = new Publication[orderSlots];
        Publication[] orderUpdatePublications = new Publication[orderSlots];
        Publication[] accountPublications = new Publication[accountSlots];
        Subscription orderFreezeAckWalSubscription = null;
        Subscription orderSubmitWalSubscription = null;
        Subscription accountSettleWalSubscription = null;
        Subscription accountFreezeWalSubscription = null;
        Subscription orderSettleAckSubscription = null;
        WalService service = null;
        WalConsumedTracker consumedTracker = null;
        try {
            // 全局 consumed.commit 是唯一提交证明：先读取最后一条完整记录，按它的各 Slot
            // 已提交边界截掉未提交 WAL 尾部，再构造 writer（writer 的主序列号从该边界继续）。
            // 旧版 *.consumed/consumed.latest 只由 loadOrBootstrap 在首次升级时生成基线。
            WalConsumedCommit restoredCommit = WalConsumedStartup.loadOrBootstrap(
                    walRoot, orderSlots, accountSlots);
            long recoveredMaxOrderId = WalConsumedStartup.truncateToCommitted(
                    walRoot, restoredCommit, orderSlots, accountSlots);
            for (int slot = 0; slot < orderSlots; slot++) {
                orderWriters[slot] = new MessageWalWriter(
                        walRoot, MessageWalKind.ORDER, slot, batchRecordsPerFile,
                        WalFormat.DEFAULT_MAX_PAYLOAD_BYTES, forceBatchRecords);
            }
            for (int slot = 0; slot < accountSlots; slot++) {
                accountWriters[slot] = new MessageWalWriter(
                        walRoot, MessageWalKind.ACCOUNT, slot, batchRecordsPerFile,
                        WalFormat.DEFAULT_MAX_PAYLOAD_BYTES, forceBatchRecords);
            }
            for (int slot = 0; slot < orderSlots; slot++) {
                orderInsertPublications[slot] = aeron.addPublication(
                        channel, topology.orderInsertStream(slot));
                orderUpdatePublications[slot] = aeron.addPublication(
                        channel, topology.orderUpdateStream(slot));
            }
            for (int slot = 0; slot < accountSlots; slot++) {
                accountPublications[slot] = aeron.addPublication(
                        channel, topology.accountRequestStream(slot));
            }
            orderFreezeAckWalSubscription = aeron.addSubscription(
                    channel, topology.orderFreezeAckWalStream());
            orderSubmitWalSubscription = aeron.addSubscription(
                    channel, topology.orderSubmitWalStream());
            accountSettleWalSubscription = aeron.addSubscription(
                    channel, topology.accountSettleWalStream());
            accountFreezeWalSubscription = aeron.addSubscription(
                    channel, topology.accountFreezeWalStream());
            orderSettleAckSubscription = aeron.addSubscription(
                    channel, topology.orderSettleAckStream());
            consumedTracker = new WalConsumedTracker(
                    walRoot, orderSlots, accountSlots,
                    WalConsumedTracker.DEFAULT_RING_CAPACITY, restoredCommit.progress(),
                    commitIntervalMillis, forceBatchRecords);
            service = new WalService(
                    channel, topology, orderInsertPublications, orderUpdatePublications,
                    accountPublications,
                    orderFreezeAckWalSubscription, orderSubmitWalSubscription,
                    accountSettleWalSubscription, accountFreezeWalSubscription,
                    orderSettleAckSubscription,
                    orderWriters, accountWriters, consumedTracker,
                    commitIntervalMillis, ringCapacity, batchRecords, batchMaxWaitMillis,
                    orderBatchMaxWaitMillis,
                    freezeAckWatermark, freezeWatermark, settleWatermark,
                    recoveredMaxOrderId);
            service.registerQueueMetrics();
            service.startThreads();
            service.openUpstreamMessagesAfterInitialization();
            return service;
        } catch (RuntimeException e) {
            if (service != null) {
                service.close();
            } else {
                closeAll(orderInsertPublications);
                closeAll(orderUpdatePublications);
                closeAll(accountPublications);
                closeQuietly(orderFreezeAckWalSubscription);
                closeQuietly(orderSubmitWalSubscription);
                closeQuietly(accountSettleWalSubscription);
                closeQuietly(accountFreezeWalSubscription);
                closeQuietly(orderSettleAckSubscription);
                for (MessageWalWriter writer : orderWriters) {
                    closeQuietly(writer);
                }
                for (MessageWalWriter writer : accountWriters) {
                    closeQuietly(writer);
                }
                closeQuietly(consumedTracker);
            }
            throw e;
        }
    }

    private void startThreads() {
        consumedTracker.start();
        for (WalSlotWorker worker : orderSlotWorkers) {
            worker.start();
        }
        for (WalSlotWorker worker : accountSlotWorkers) {
            worker.start();
        }
        orderThread.start();
        accountThread.start();
        settleAckThread.start();
    }

    /** WAL 全部消费线程就绪后才打开上游消费闸门，启动过程中的初始值为 false。 */
    private void openUpstreamMessagesAfterInitialization() {
        upstreamMessageGate.writeLock().lock();
        try {
            if (upstreamMessagesInitialized) {
                throw new IllegalStateException("WAL upstream message gate already initialized");
            }
            upstreamMessagesInitialized = true;
            upstreamMessagesRunning = pendingRestarts.isEmpty();
        } finally {
            upstreamMessageGate.writeLock().unlock();
        }
    }

    /**
     * 专用 {@code wal-settle-ack-consumer} 线程：订阅 Order update 发出的 settle ack
     * 控制流。每条消息是 {@link SettleAckBatchRecordCodec.Record}，逐条把
     * {@code (orderSlot, CANCEL/FREEZE_ACK, sequence)} 用一条全局 commit 提交。
     * 这类消息没有下游 WAL 批次或 WAL 文件，不写 WAL、不路由下游。
     */
    private void runSettleAckConsumer() {
        IdleStrategy idle = AeronIdleStrategies.create();
        FragmentAssembler assembler = new FragmentAssembler(
                (buffer, offset, length, header) -> {
                    if (length <= 0) {
                        return;
                    }
                    byte[] payload = new byte[length];
                    buffer.getBytes(offset, payload);
                    try {
                        SettleAckBatchRecordCodec.Record record =
                                SettleAckBatchRecordCodec.decode(payload);
                        List<WalConsumedProgress> updates =
                                new ArrayList<>(record.entries().size());
                        for (SettleAckBatchRecordCodec.Entry entry : record.entries()) {
                            updates.add(new WalConsumedProgress(
                                    entry.orderSlot(),
                                    WalConsumedMsgType.fromSettleAck(entry.msgType()),
                                    entry.sequence()));
                        }
                        // 同一 SACK 消息的全部确认条目在一条全局 commit 记录中原子提交。
                        consumedTracker.commitProgress(updates);
                        settleAckEntries.addAndGet(record.entries().size());
                        settleAckMessages.incrementAndGet();
                    } catch (RuntimeException e) {
                        settleAckErrors.incrementAndGet();
                        LOG.log(Level.ERROR,
                                "WAL settle-ack consumer failed to process a record", e);
                    }
                });
        try {
            while (running) {
                upstreamMessageGate.readLock().lock();
                if (!upstreamMessagesRunning) {
                    upstreamMessageGate.readLock().unlock();
                    LockSupport.parkNanos(UPSTREAM_PAUSED_POLL_NANOS);
                    continue;
                }
                try {
                    int fragments = orderSettleAckSubscription.poll(assembler, 256);
                    idle.idle(fragments);
                } finally {
                    upstreamMessageGate.readLock().unlock();
                }
            }
        } catch (RuntimeException e) {
            settleAckErrors.incrementAndGet();
            LOG.log(Level.ERROR, "WAL settle-ack consumer failed", e);
        }
    }

    /**
     * 注册本服务的全部队列指标：Order/Account WAL 入口累计记录、Slot 累计序列号，
     * 以及每个 Slot writer 的待提交批占用。Ring 指标由 {@link WalSlotRing} 自行注册。
     */
    private void registerQueueMetrics() {
        QueueMetricsRegistry.register(QueueMetrics.of(
                "wal-order-queue-records", this::orderConsumed, () -> -1));
        QueueMetricsRegistry.register(QueueMetrics.of(
                "wal-order-queue-persisted-records", this::orderPersisted, () -> -1));
        QueueMetricsRegistry.register(QueueMetrics.of(
                "wal-order-queue-distributed-records", this::orderDistributed, () -> -1));
        QueueMetricsRegistry.register(QueueMetrics.of(
                "wal-account-queue-records", this::accountConsumed, () -> -1));
        QueueMetricsRegistry.register(QueueMetrics.of(
                "wal-account-queue-persisted-records", this::accountPersisted, () -> -1));
        QueueMetricsRegistry.register(QueueMetrics.of(
                "wal-account-queue-distributed-records", this::accountDistributed, () -> -1));
        QueueMetricsRegistry.register(QueueMetrics.of(
                "wal-errors", this::errorCount, () -> -1));
        QueueMetricsRegistry.register(QueueMetrics.of(
                "wal-consumed-progress-queue",
                consumedTracker::pendingEvents, consumedTracker::ringCapacity));
        // freeze-ack 水位平衡计数器（记录数，当前值=可继续放行的冻结账单余量）；capacity=-1
        // 表示不是有界队列，不被 QueueGuard 当作容量占用比例统计，只在 /queues 暴露当前值。
        QueueMetricsRegistry.register(QueueMetrics.of(
                "wal-freeze-ack-watermark-records",
                this::freezeAckWatermark, () -> -1));
        // freeze aeron 水位平衡计数器（记录数，当前值=还能继续消费的新单/insert 批余量）；capacity=-1。
        QueueMetricsRegistry.register(QueueMetrics.of(
                "wal-freeze-watermark-records",
                this::freezeWatermark, () -> -1));
        // settle aeron 水位平衡计数器（记录数，当前值=还可占位的在途配额）；capacity=-1。
        QueueMetricsRegistry.register(QueueMetrics.of(
                "wal-settle-watermark-records",
                this::settleWatermark, () -> -1));
        for (int slot = 0; slot < orderWriters.length; slot++) {
            final int orderSlot = slot;
            QueueMetricsRegistry.register(QueueMetrics.of(
                    "wal-order-slot-" + slot + "-records",
                    () -> orderSequence(orderSlot), () -> -1));
            QueueMetricsRegistry.register(QueueMetrics.of(
                    "wal-order-slot-" + slot + "-writer-pending-records",
                    () -> orderWriters[orderSlot].pendingRecords(),
                    () -> orderWriters[orderSlot].forceBatchRecords()));
        }
        for (int slot = 0; slot < accountWriters.length; slot++) {
            final int accountSlot = slot;
            QueueMetricsRegistry.register(QueueMetrics.of(
                    "wal-account-slot-" + slot + "-records",
                    () -> accountSequence(accountSlot), () -> -1));
            QueueMetricsRegistry.register(QueueMetrics.of(
                    "wal-account-slot-" + slot + "-writer-pending-records",
                    () -> accountWriters[accountSlot].pendingRecords(),
                    () -> accountWriters[accountSlot].forceBatchRecords()));
        }
    }

    /** 与 {@link #registerQueueMetrics()} 对应，关闭时清理本服务注册的所有队列名。 */
    private void unregisterQueueMetrics() {
        QueueMetricsRegistry.unregister("wal-order-queue-records");
        QueueMetricsRegistry.unregister("wal-order-queue-persisted-records");
        QueueMetricsRegistry.unregister("wal-order-queue-distributed-records");
        QueueMetricsRegistry.unregister("wal-account-queue-records");
        QueueMetricsRegistry.unregister("wal-account-queue-persisted-records");
        QueueMetricsRegistry.unregister("wal-account-queue-distributed-records");
        QueueMetricsRegistry.unregister("wal-errors");
        QueueMetricsRegistry.unregister("wal-consumed-progress-queue");
        QueueMetricsRegistry.unregister("wal-freeze-ack-watermark-records");
        QueueMetricsRegistry.unregister("wal-freeze-watermark-records");
        QueueMetricsRegistry.unregister("wal-settle-watermark-records");
        for (int slot = 0; slot < orderWriters.length; slot++) {
            QueueMetricsRegistry.unregister("wal-order-slot-" + slot + "-records");
            QueueMetricsRegistry.unregister(
                    "wal-order-slot-" + slot + "-writer-pending-records");
        }
        for (int slot = 0; slot < accountWriters.length; slot++) {
            QueueMetricsRegistry.unregister("wal-account-slot-" + slot + "-records");
            QueueMetricsRegistry.unregister(
                    "wal-account-slot-" + slot + "-writer-pending-records");
        }
    }

    public String channel() {
        return channel;
    }

    public SlotStreamTopology topology() {
        return topology;
    }

    /** Order Slot 队列当前已分配到的批次序列号（0 表示尚无批次）。 */
    public long orderSequence(int slot) {
        return orderSequences[slot].get();
    }

    /** Account Slot 队列当前已分配到的批次序列号。 */
    public long accountSequence(int slot) {
        return accountSequences[slot].get();
    }

    /** 取下一个系统订单号（仅 wal-order-consumer 线程调用）；溢出保护避免回绕成 0/负数。 */
    private long nextOrderId() {
        long next = orderIdSequence.incrementAndGet();
        if (next <= 0L) {
            throw new IllegalStateException("WAL orderId sequence exhausted");
        }
        return next;
    }

    /**
     * 某条上游通道最后已提交的批次序列号（来自全局 consumed.commit 内存态）。
     * {@code msgType} 即 WAL 批次记录的 typeSource（ORDER_INSERT/ORDER_UPDATE/ACCOUNT）；
     * 0 表示尚无已消费批次。与统计 payload 业务消息条数的 {@link #orderConsumed()}
     * 等不同，这里计的是批次级序列号。
     */
    public long consumedSequence(int slotSource, WalBatchRecord.TypeSource msgType) {
        return consumedTracker.lastConsumed(slotSource, msgType);
    }

    /**
     * 某条 consumed 通道（含 settle ack 的 ORDER_CANCEL/ORDER_FREEZE_ACK）最后已消费的
     * 批次序列号；0 表示尚无已消费批次。
     */
    public long consumedSequence(int slotSource, WalConsumedMsgType msgType) {
        return consumedTracker.lastConsumed(slotSource, msgType);
    }

    /**
     * 只读查询一个模型 Slot 管理范围内全部 WAL 上游已消费序列。
     *
     * <p>本方法保留 WAL 上游 consumed 的原始观测口径，<b>不是</b>重启申请/完成接口的
     * 返回值。重启流程使用的 applied 水位见 {@link #appliedSequences}、
     * {@link #requestRestart} 与 {@link #completeRestart}。本方法不改变消费闸门。
     *
     * <p>Order Slot 返回共享序列号空间中的 insert/update 批次通道，以及由 Order update
     * settle ack 推进的 cancel/freezeAck 确认通道；Account Slot 的 freeze/settle 命令在
 * 当前 WAL 中合批为一个 ACCOUNT 通道，因此只返回该通道。各通道值取自 tracker 已处理的最新
 * 内存全局快照（不等待 force）；0 表示尚未提交。刚发布到 tracker 队列但尚未处理的事件可短暂
 * 不包含在内，需要稳定快照时先关闭上游消费并等待 tracker 收口。distributed 同样来自 tracker
 * 最新状态，不保证跨字段同一时点。此方法不访问 WAL 文件或等待落盘。</p>
     *
     * @throws IllegalArgumentException model 为空或 Slot 超出当前 WAL 拓扑范围
     */
    public WalConsumedQueryResult consumedSequences(WalConsumedModel model, int slot) {
        if (model == null) {
            throw new IllegalArgumentException("model must not be null");
        }
        List<WalConsumedProgress> committed = consumedTracker.snapshot();
        return switch (model) {
            case ORDER_SLOT -> {
                requireConsumedSlot(model, slot, topology.orderSlotCount());
                long insert = committedSequence(
                        committed, slot, WalConsumedMsgType.ORDER_INSERT);
                long update = committedSequence(
                        committed, slot, WalConsumedMsgType.ORDER_UPDATE);
                yield WalConsumedQueryResult.orderSlot(
                        slot,
                        insert,
                        update,
                        committedSequence(committed, slot, WalConsumedMsgType.ORDER_CANCEL),
                        committedSequence(committed, slot, WalConsumedMsgType.ORDER_FREEZE_ACK),
                        consumedTracker.orderDistributed(slot),
                        Math.max(insert, update));
            }
            case ACCOUNT_SLOT -> {
                requireConsumedSlot(model, slot, topology.accountSlotCount());
                long account = committedSequence(
                        committed, slot, WalConsumedMsgType.ACCOUNT);
                yield WalConsumedQueryResult.accountSlot(
                        slot,
                        account,
                        consumedTracker.accountDistributed(slot),
                        account);
            }
        };
    }

    /**
     * 重启申请/完成响应的应用水位快照。Order 的 insert/update 取各 Account Slot 自己
     * 上报的独立 applied 的最大值；Account 取该 Slot 自己上报的 account applied。
     * cancel/freezeAck 仍是 settle ack 确认的已消费通道；distributed 保持为 WAL 成功
     * offer 下游后的最高批次序列号；walCommittedSeq 为 WAL 文件已提交的最高批次序列号
     * （Order 取 insert/update 已提交通道最大值），作为重启回放上界。
     *
     * <p>应用/已分发水位可能落后于 WAL committed progress（例如提交后尚未分发即崩溃）：
     * 重启回放会覆盖到 walCommittedSeq，回放区间内高于 applied 水位的批次需要重发产出。
     * 控制记录尚未被 WAL 对侧消费时水位保持原值，属于保守偏低，不会跳过待补发输出。</p>
     *
     * <p>本方法只读，不关闭消费闸门。{@link #requestRestart} 与
     * {@link #completeRestart} 的响应使用同一口径。</p>
     */
    public WalConsumedQueryResult appliedSequences(WalConsumedModel model, int slot) {
        validateConsumedTarget(model, slot);
        long walCommittedSeq = walCommittedProgress(model, slot);
        return switch (model) {
            case ORDER_SLOT -> WalConsumedQueryResult.orderSlot(
                    slot,
                    consumedTracker.maxOrderInsertApplied(slot),
                    consumedTracker.maxOrderUpdateApplied(slot),
                    consumedTracker.lastConsumed(slot, WalConsumedMsgType.ORDER_CANCEL),
                    consumedTracker.lastConsumed(slot, WalConsumedMsgType.ORDER_FREEZE_ACK),
                    consumedTracker.orderDistributed(slot),
                    walCommittedSeq);
            case ACCOUNT_SLOT -> WalConsumedQueryResult.accountSlot(
                    slot,
                    consumedTracker.accountApplied(slot),
                    consumedTracker.accountDistributed(slot),
                    walCommittedSeq);
        };
    }

    /**
     * 该 Slot WAL 已提交进度（WAL 文件可恢复的提交上界）：Order 为 insert/update 两个
     * 文件型通道进度的最大值（与 {@code WalConsumedWalTruncator} 的提交边界一致），
     * Account 为 ACCOUNT 通道进度。
     */
    private long walCommittedProgress(WalConsumedModel model, int slot) {
        return switch (model) {
            case ORDER_SLOT -> Math.max(
                    consumedTracker.lastConsumed(slot, WalConsumedMsgType.ORDER_INSERT),
                    consumedTracker.lastConsumed(slot, WalConsumedMsgType.ORDER_UPDATE));
            case ACCOUNT_SLOT ->
                    consumedTracker.lastConsumed(slot, WalConsumedMsgType.ACCOUNT);
        };
    }

    /**
     * 该模型 Slot 已成功写入下游 Aeron 队列的最高 WAL 批次序列号。值来自全局
     * consumed.commit（每次 offer 成功后把更新发布到 tracker 异步队列，由 tracker 批量 force；
     * WAL 启动时恢复，未收口前可短暂落后于已入队值）；
     * Order insert/update 共用同一 Slot 序列号空间，返回覆盖两条 lane 的最高已分发号。
     * 不使用 WAL 文件扫描推断，也不会在 WAL 进程重启后归零。
     */
    public long distributedSequence(WalConsumedModel model, int slot) {
        validateConsumedTarget(model, slot);
        return switch (model) {
            case ORDER_SLOT -> consumedTracker.orderDistributed(slot);
            case ACCOUNT_SLOT -> consumedTracker.accountDistributed(slot);
        };
    }

    /**
     * 上游消息消费是否开启。启动前默认为 false，WAL 初始化完成后为 true；重启申请
     * 关闭闸门，只有全部已申请的模型 Slot 都完成重启后才重新打开。
     */
    public boolean upstreamMessagesRunning() {
        return upstreamMessagesRunning;
    }

    /**
     * 持写锁关闭上游消费闸门并等待在途消费收口，然后返回该模型 Slot 的稳定 applied
     * 快照（接口参数与响应结构保持原 consumed 查询约定）。其中 order insert/update 取
     * 各 Account Slot 自己上报的独立 applied 的最大值，account 取该槽独立 applied；
     * distributed 是 tracker 已处理并持久化到 consumed.commit 的最高已分发批次号；
     * walCommittedSeq 是 WAL 已提交进度（Order 取 insert/update 已提交通道最大值，
     * Account 取 ACCOUNT 通道），作为重启回放上界。
     *
     * <p>申请先登记 {@code model+slot} 再关闸；重复申请同一目标幂等。关闭期间
     * Order、Account、Order freeze-ack 与 settle-ack 上游输入都不再 poll，已在途的一轮
     * 消费/poll 完成并返回后才释放写锁，且等待 consumed tracker 处理完已经发布的事件，
     * 因此返回后不会再有上游读取或 consumed 进度推进。未满批的 WAL 内存待提交消息留在
     * 原缓冲，待重启完成重新开闸后继续 flush；已写 Ring/WAL 的批次由 Slot writer 正常
     * 落盘，且返回前会等待 writer 将 WAL committed progress 覆盖的批次写入并提交 WAL 文件，
     * 保证恢复方可以从备份位点读到 committed 上界的全部 WAL 帧。</p>
     *
     * @throws IllegalArgumentException model 为空或 slot 超出当前 WAL 拓扑
     * @throws IllegalStateException    WAL 已关闭，或等待 consumed tracker 收口超时
     */
    public WalConsumedQueryResult requestRestart(WalConsumedModel model, int slot) {
        validateConsumedTarget(model, slot);
        upstreamMessageGate.writeLock().lock();
        try {
            if (!running) {
                throw new IllegalStateException("WAL service is closed");
            }
            pendingRestarts.add(new RestartTarget(model, slot));
            upstreamMessagesRunning = false;
            if (!consumedTracker.awaitProcessed(
                    RESTART_SNAPSHOT_DRAIN_TIMEOUT_MILLIS * 1_000_000L)) {
                throw new IllegalStateException(
                        "timed out draining WAL consumed tracker after restart request: "
                                + "model=" + model.apiName() + " slot=" + slot);
            }
            if (!awaitReplayUpperPersisted(model, slot)) {
                throw new IllegalStateException(
                        "timed out persisting WAL batches through committed progress after "
                                + "restart request: model=" + model.apiName()
                                + " slot=" + slot);
            }
            return appliedSequences(model, slot);
        } finally {
            upstreamMessageGate.writeLock().unlock();
        }
    }

    /**
     * 重启完成通知。移除该 {@code model+slot} 的重启申请；仅当没有其它未完成申请时
     * 重新打开上游消费闸门。对不存在/重复的完成通知保持幂等，不会越过其它待重启目标
     * 提前开闸；完成后的响应仍为该模型 Slot 的 applied 快照。
     *
     * @throws IllegalArgumentException model 为空或 slot 超出当前 WAL 拓扑
     * @throws IllegalStateException    WAL 已关闭
     */
    public WalConsumedQueryResult completeRestart(WalConsumedModel model, int slot) {
        validateConsumedTarget(model, slot);
        upstreamMessageGate.writeLock().lock();
        try {
            if (!running) {
                throw new IllegalStateException("WAL service is closed");
            }
            pendingRestarts.remove(new RestartTarget(model, slot));
            upstreamMessagesRunning =
                    upstreamMessagesInitialized && pendingRestarts.isEmpty();
            return appliedSequences(model, slot);
        } finally {
            upstreamMessageGate.writeLock().unlock();
        }
    }

    private void validateConsumedTarget(WalConsumedModel model, int slot) {
        if (model == null) {
            throw new IllegalArgumentException("model must not be null");
        }
        switch (model) {
            case ORDER_SLOT -> requireConsumedSlot(
                    model, slot, topology.orderSlotCount());
            case ACCOUNT_SLOT -> requireConsumedSlot(
                    model, slot, topology.accountSlotCount());
        }
    }

    /**
     * 等待本 Slot 已分发与 WAL committed progress 覆盖的批次全部经 Slot writer 写入 WAL 文件，
     * 再提交已写缓冲，使重启回放进程能按返回的 committed progress 完整读取
     * {@code (backupSeq, committedSeq]} 的 WAL 帧。调用方已持有上游写锁，不会再有新批次
     * 分配序列号；Slot writer 仍可继续落盘已进入 Ring 的批次。
     */
    private boolean awaitReplayUpperPersisted(WalConsumedModel model, int slot) {
        long target = Math.max(distributedSequence(model, slot), walCommittedProgress(model, slot));
        if (target <= 0L) {
            return true;
        }
        MessageWalWriter writer = model == WalConsumedModel.ORDER_SLOT
                ? orderWriters[slot] : accountWriters[slot];
        long deadline = System.nanoTime() + RESTART_WAL_PERSIST_TIMEOUT_MILLIS * 1_000_000L;
        while (writer.lastSequence() < target) {
            if (!running || System.nanoTime() >= deadline
                    || Thread.currentThread().isInterrupted()) {
                return false;
            }
            LockSupport.parkNanos(1_000_000L);
        }
        // lastSequence 在 append 时更新，可能仍在写缓冲中；commit 把缓冲/ fsync 落实到文件。
        writer.commit();
        return true;
    }

    private static void requireConsumedSlot(
            WalConsumedModel model, int slot, int slotCount) {
        if (slot < 0 || slot >= slotCount) {
            throw new IllegalArgumentException(
                    "slot out of range for " + model.apiName() + ": " + slot
                            + " (slotCount=" + slotCount + ")");
        }
    }

    private static long committedSequence(
            List<WalConsumedProgress> committed, int slot, WalConsumedMsgType msgType) {
        for (WalConsumedProgress item : committed) {
            if (item.slotSource() == slot && item.msgType() == msgType) {
                return item.sequence();
            }
        }
        return 0L;
    }

    /** 一份全局 consumed 提交状态：所有通道来自同一份 consumed.commit 记录。 */
    public List<WalConsumedProgress> consumedProgress() {
        return consumedTracker.snapshot();
    }

    /** 本 WAL 实例已成功写出的全局 consumed commit 记录数（含 applied 补写）。 */
    public long consumedCommitCount() {
        return consumedTracker.commitCount();
    }

    /** 最后一条已持久化全局 consumed commit 的单调序号。 */
    public long consumedCommitSequence() {
        return consumedTracker.commitSequence();
    }

    /** 仅补写 applied 快照（consumed 进度不变）的全局 commit 记录数。 */
    public long consumedAppliedSnapshotCount() {
        return consumedTracker.snapshotCount();
    }

    /** @deprecated consumed 已收束为单一全局提交日志；该旧名返回 {@link #consumedCommitCount()}。 */
    @Deprecated
    public long consumedCheckpointCount() {
        return consumedCommitCount();
    }

    /** @deprecated 已无 consumed.latest；该旧名返回 applied 快照补写记录数。 */
    @Deprecated
    public long consumedLatestSnapshotCount() {
        return consumedAppliedSnapshotCount();
    }

    /** consumed tracker 处理事件时捕获的异常数。 */
    public long consumedTrackerErrorCount() {
        return consumedTracker.errorCount();
    }

    /** 已消费的 settle ack Aeron 消息数。 */
    public long settleAckMessages() {
        return settleAckMessages.get();
    }

    /** 已应用的 settle ack 条目数（每条消息最多含多个 orderSlot/msgType 条目）。 */
    public long settleAckEntries() {
        return settleAckEntries.get();
    }

    /** settle ack 订阅消费/解码异常数（已包含在 {@link #errorCount()} 中）。 */
    public long settleAckErrorCount() {
        return settleAckErrors.get();
    }

    /** 当前水位平衡计数器（记录数）：还可继续消费的冻结账单余量。 */
    public int freezeAckWatermark() {
        return freezeAckWatermark.get();
    }

    /** 当前 freeze aeron 水位平衡计数器（记录数）：还可继续占位的在途配额。 */
    public int freezeWatermark() {
        return freezeWatermark.get();
    }

    /** 当前 settle aeron 水位平衡计数器（记录数）：还可继续占位的在途配额。 */
    public int settleWatermark() {
        return settleWatermark.get();
    }

    public long orderConsumed() {
        return orderConsumer.consumed.get();
    }

    public long orderPersisted() {
        long persisted = 0L;
        for (WalSlotWorker worker : orderSlotWorkers) {
            persisted += worker.persistedCount();
        }
        return persisted;
    }

    public long orderDistributed() {
        return orderConsumer.distributed.get();
    }

    /**
     * {@code wal-order-consumer} 的常开埋点快照（JSON）：分发速率、逐阶段耗时与计数器。
     * 口径见 {@link OrderWalConsumerStats}。
     */
    public String orderConsumerStatsJson() {
        return orderConsumer.statsJson();
    }

    /**
     * {@code wal-account-consumer} 的常开大颗粒埋点快照（JSON）：分发速率、粗粒度阶段耗时与计数器。
     * 口径见 {@link AccountWalConsumerStats}。
     */
    public String accountConsumerStatsJson() {
        return accountConsumer.accountStatsJson();
    }

    public long accountConsumed() {
        return accountConsumer.consumed.get();
    }

    public long accountPersisted() {
        long persisted = 0L;
        for (WalSlotWorker worker : accountSlotWorkers) {
            persisted += worker.persistedCount();
        }
        return persisted;
    }

    public long accountDistributed() {
        return accountConsumer.distributed.get();
    }

    public long errorCount() {
        long errors = orderConsumer.errors.get() + accountConsumer.errors.get();
        for (WalSlotWorker worker : orderSlotWorkers) {
            errors += worker.errorCount();
        }
        for (WalSlotWorker worker : accountSlotWorkers) {
            errors += worker.errorCount();
        }
        errors += settleAckErrors.get();
        errors += consumedTracker.errorCount();
        return errors;
    }

    @Override
    public void close() {
        running = false;
        upstreamMessageGate.writeLock().lock();
        try {
            upstreamMessagesRunning = false;
        } finally {
            upstreamMessageGate.writeLock().unlock();
        }
        unregisterQueueMetrics();
        joinQuietly(orderThread);
        joinQuietly(accountThread);
        joinQuietly(settleAckThread);
        // 所有 consumed 生产者线程均已返回：关闭 tracker 会排空队列，并在 applied 变化时
        // 补写最后一条全局 consumed.commit 记录。
        closeQuietly(consumedTracker);
        for (WalSlotWorker worker : orderSlotWorkers) {
            closeQuietly(worker);
        }
        for (WalSlotWorker worker : accountSlotWorkers) {
            closeQuietly(worker);
        }
        closeQuietly(orderFreezeAckWalSubscription);
        closeQuietly(orderSubmitWalSubscription);
        closeQuietly(accountSettleWalSubscription);
        closeQuietly(accountFreezeWalSubscription);
        closeQuietly(orderSettleAckSubscription);
        closeAll(orderInsertPublications);
        closeAll(orderUpdatePublications);
        closeAll(accountPublications);
        for (MessageWalWriter writer : orderWriters) {
            closeQuietly(writer);
        }
        for (MessageWalWriter writer : accountWriters) {
            closeQuietly(writer);
        }
        for (WalSlotRing ring : orderRings) {
            closeQuietly(ring);
        }
        for (WalSlotRing ring : accountRings) {
            closeQuietly(ring);
        }
    }

    private static void joinQuietly(Thread thread) {
        try {
            thread.join(2_000L);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private static void closeAll(Object[] resources) {
        for (Object resource : resources) {
            closeQuietly(resource);
        }
    }

    private static void closeQuietly(Object resource) {
        if (resource == null) {
            return;
        }
        try {
            if (resource instanceof Subscription subscription) {
                subscription.close();
            } else if (resource instanceof Publication publication) {
                publication.close();
            } else if (resource instanceof MessageWalWriter writer) {
                writer.close();
            } else if (resource instanceof AutoCloseable closeable) {
                closeable.close();
            }
        } catch (Exception ignored) {
            // best effort
        }
    }

    /**
     * Account 入口的每轮优先级轮询：优先队列最多 {@link #POLL_FRAGMENTS} 个 fragment，
     * 随后次优先队列最多 {@link #POLL_FRAGMENTS} 个 fragment。
     */
    static int pollPriority(
            FragmentPoller priorityPoller,
            FragmentPoller secondaryPoller,
            FragmentHandler handler) {
        return pollPriority(
                priorityPoller, secondaryPoller, handler, handler, POLL_FRAGMENTS);
    }

    /**
     * 每轮先 poll 优先队列，再 poll 次优先队列，每个队列最多 {@code fragmentLimit} 个
     * fragment；优先队列为空时仍会继续 poll 次优先队列。Order 入口固定使用
     * {@link #ORDER_POLL_FRAGMENTS}，两条队列各自使用独立的 assembler/processor。
     */
    static int pollPriority(
            FragmentPoller priorityPoller,
            FragmentPoller secondaryPoller,
            FragmentHandler priorityHandler,
            FragmentHandler secondaryHandler,
            int fragmentLimit) {
        int fragments = priorityPoller.poll(priorityHandler, fragmentLimit);
        fragments += secondaryPoller.poll(secondaryHandler, fragmentLimit);
        return fragments;
    }

    /**
     * 水位原子占位（settle / freeze / freeze-ack 共用）：{@code num = addAndGet(-reserve)}
     * 为负表示可用余额不足，立即加回占位（{@code add(reserve)}）并返回 {@code false}
     * （调用方跳过本轮消费）；占位成功返回 {@code true}。
     */
    static boolean tryReserveWatermark(AtomicInteger watermark, int reserve) {
        if (watermark.addAndGet(-reserve) < 0) {
            watermark.addAndGet(reserve);
            return false;
        }
        return true;
    }

    /**
     * 拉取消息后返还超占位：把 {@code reserve - consumedRecords} 加回水位。
     * 正常 {@code consumedRecords <= reserve}；若实际消费超过占位数则以负差额补扣，
     * 保证净扣减始终等于实际消费条数。
     */
    static void refundWatermark(
            AtomicInteger watermark, int reserve, int consumedRecords) {
        watermark.addAndGet(reserve - consumedRecords);
    }

    /** 将 Subscription#poll 适配为优先级轮询使用的函数式入口（便于单测）。 */
    @FunctionalInterface
    interface FragmentPoller {
        int poll(FragmentHandler handler, int fragmentLimit);
    }

    /** 将 Subscription#controlledPoll 适配为 Account 入口批次计数轮询的函数式入口。 */
    @FunctionalInterface
    interface ControlledPoller {
        int controlledPoll(ControlledFragmentHandler handler, int fragmentLimit);
    }

    /** 重启申请的去重键：同一模型 Slot 的重复申请只保留一个未完成项。 */
    private record RestartTarget(WalConsumedModel model, int slot) {
    }

    /**
     * 一组优先/次优先 WAL 入口队列的消费线程：路由 → 分配序列号 → 发布到对应 Slot Ring
     * （WAL 队列）→ 分发到下游 Slot 队列。
     */
    private final class QueueConsumer implements Runnable {

        private final MessageWalKind kind;
        private final FragmentPoller priorityPoller;
        private final FragmentPoller secondaryPoller;
        private final ControlledPoller priorityControlledPoller;
        private final ControlledPoller secondaryControlledPoller;
        private final WalSlotRing[] rings;
        private final Publication[] orderInsertPublications;
        private final Publication[] orderUpdatePublications;
        private final Publication[] accountPublications;
        private final AtomicLong[] sequences;
        private final int batchRecords;
        private final long batchMaxWaitNanos;
        /** Order 列表自适应等待上限（配置 wal.order-batch-max-wait-ms，默认 10ms）。 */
        private final long orderBatchMaxWaitNanos;
        /**
         * 当前 Order 下一批未满批时的等待时长（纳秒）：每次提交批次前按
         * 批记录数/100 ms 计算（上限 orderBatchMaxWaitNanos）；本轮取不到消息时置 0。
         * 仅 Order consumer 线程读写。
         */
        private long orderBatchWaitNanos;
        /** Account consumer：按目标 Slot 暂存的连续缓冲待提交批次。 */
        private final AccountPendingBatch[] pendingBatches;
        /** Order consumer：按目标 Slot 暂存的待满 1000 条或超时投送的 newOrder 列表。 */
        private final PendingBatch[] orderInsertPending;
        /** Order consumer：按目标 Slot 暂存的待满 1000 条或超时投送的 freezeAck/cancelOrder 列表。 */
        private final PendingBatch[] orderUpdatePending;
        /** Account 批级连续缓冲池：批次提交后由 writer/分发双引用释放复用。 */
        private final WalBatchPayloadPool accountPayloadPool = new WalBatchPayloadPool();
        /** Account 入站批次信封复用解码视图（单线程消费）。 */
        private final AccountCommandBatchCodec.DecodedView accountBatchView =
                new AccountCommandBatchCodec.DecodedView();
        /** Account 入站消息 payload 复用缓冲（按需扩到单帧最大信封长度）。 */
        private byte[] accountPayloadBuffer = new byte[0];
        private final AtomicLong consumed = new AtomicLong();
        private final AtomicLong distributed = new AtomicLong();
        private final AtomicLong errors = new AtomicLong();
        /** 本轮 poll 从 order-freeze-ack-wal 消费的 FREEZE_ACK 条数（仅 Order consumer 线程写）。 */
        private int pollFreezeAckRecords;
        /** 本轮 poll 从 order-submit-wal 消费的 NEW_ORDER 条数（仅 Order consumer 线程写）。 */
        private int pollSubmitNewOrderRecords;
        /** 本轮 poll 从 order-submit-wal 消费的 CANCEL 条数（仅 Order consumer 线程写）。 */
        private int pollSubmitCancelRecords;
        /** 本轮 poll 从 account-settle-wal 消费的 Account 命令条数（仅 Account consumer 线程写）。 */
        private int pollSettleCommandRecords;
        /** 本轮 poll 从 account-freeze-wal 消费的 Account 命令条数（仅 Account consumer 线程写）。 */
        private int pollFreezeCommandRecords;
        /** 本轮 poll 从 account-settle-wal 处理的完整批次消息数（仅 Account consumer 线程写）。 */
        private int pollSettleMessages;
        /** 本轮 poll 从 account-freeze-wal 处理的完整批次消息数（仅 Account consumer 线程写）。 */
        private int pollFreezeMessages;
        /** 仅 Order consumer 非空：常开、低开销的速率与阶段耗时统计。 */
        private final OrderWalConsumerStats stats;
        /** 仅 Account consumer 非空：常开大颗粒耗时统计。 */
        private final AccountWalConsumerStats accountStats;
        /** 上游已消费批次序列号进度队列（Order/Account consumer 共用同一个 Disruptor）。 */
        private final WalConsumedTracker consumedTracker;
        /**
         * Account 本轮已写入 WAL Ring、但尚未获得全局 commit 的 ACCOUNT 批次进度与下游
         * 分发载荷。只有 commitAndDispatchAccountOutputs 成功写出全局 commit 后才清空并分发。
         */
        private final Map<Integer, Long> pendingAccountProgress = new LinkedHashMap<>();
        private final List<AccountDispatch> pendingAccountDispatches = new ArrayList<>();
        /** -Dexchange.offer.breakdown=true 时启用 offer 内部逐 fragment 递归诊断。 */
        private final boolean offerBreakdown;
        private final OfferBreakdownProbe offerProbe;
        private volatile boolean forceOperations;
        /** 信封复用缓冲初始大小（典型信封 ~50–110 KB，预热后不再增长）。 */
        private static final int ENVELOPE_BUFFER_BYTES = 128 * 1024;
        /**
         * 单线程分发信封复用缓冲（Order/Account consumer 实例各自独占）：encode→offer 同步完成，
         * Aeron offer 同步拷贝后可复用；按本次信封精确长度按需增长。
         */
        private byte[] envelopeBuffer = new byte[ENVELOPE_BUFFER_BYTES];
        private final boolean orderTracing;
        private final String messageStage;
        private final String copyStage;
        private final String routeStage;
        private final String routeDecodeStage;
        private final String routeSlotStage;
        private final String flushStage;
        private final String[] ringPublishStages;
        private final String[] ringPublishAttemptStages;
        private final String[] ringPublishWaitStages;
        private final String[] envelopeStages;
        private final String[] dispatchOfferStages;
        private final String[] dispatchAttemptStages;
        private final String[] dispatchWaitStages;

        private QueueConsumer(
                MessageWalKind kind,
                Subscription prioritySubscription,
                Subscription secondarySubscription,
                WalSlotRing[] rings,
                Publication[] orderInsertPublications,
                Publication[] orderUpdatePublications,
                Publication[] accountPublications,
                AtomicLong[] sequences,
                int batchRecords,
                long batchMaxWaitNanos,
                long orderBatchMaxWaitNanos,
                OrderWalConsumerStats stats,
                AccountWalConsumerStats accountStats,
                WalConsumedTracker consumedTracker) {
            this.kind = kind;
            this.stats = stats;
            this.accountStats = accountStats;
            this.consumedTracker = consumedTracker;
            this.offerBreakdown = stats != null
                    && Boolean.getBoolean("exchange.offer.breakdown");
            this.offerProbe = offerBreakdown ? new OfferBreakdownProbe(stats) : null;
            this.priorityPoller = prioritySubscription::poll;
            this.secondaryPoller = secondarySubscription::poll;
            this.priorityControlledPoller = prioritySubscription::controlledPoll;
            this.secondaryControlledPoller = secondarySubscription::controlledPoll;
            this.rings = rings;
            this.orderInsertPublications = orderInsertPublications;
            this.orderUpdatePublications = orderUpdatePublications;
            this.accountPublications = accountPublications;
            this.sequences = sequences;
            this.batchRecords = batchRecords;
            this.batchMaxWaitNanos = batchMaxWaitNanos;
            this.orderBatchMaxWaitNanos = orderBatchMaxWaitNanos;
            this.pendingBatches = new AccountPendingBatch[rings.length];
            this.orderInsertPending = new PendingBatch[rings.length];
            this.orderUpdatePending = new PendingBatch[rings.length];
            for (int i = 0; i < rings.length; i++) {
                this.pendingBatches[i] = new AccountPendingBatch();
                this.orderInsertPending[i] = new PendingBatch();
                this.orderUpdatePending[i] = new PendingBatch();
            }
            this.orderTracing = kind == MessageWalKind.ORDER;
            String prefix = "wal." + kind.directoryName() + ".";
            this.messageStage = prefix + "message";
            this.copyStage = prefix + "copy";
            this.routeStage = prefix + "route";
            this.routeDecodeStage = routeStage + ".decode";
            this.routeSlotStage = routeStage + ".slot";
            this.flushStage = prefix + "flush";
            this.ringPublishStages = new String[rings.length];
            this.ringPublishAttemptStages = new String[rings.length];
            this.ringPublishWaitStages = new String[rings.length];
            this.envelopeStages = new String[rings.length];
            this.dispatchOfferStages = new String[rings.length];
            this.dispatchAttemptStages = new String[rings.length];
            this.dispatchWaitStages = new String[rings.length];
            for (int i = 0; i < rings.length; i++) {
                String flushSlot = flushStage + ".slot" + i;
                this.ringPublishStages[i] = flushSlot + ".ring_publish";
                this.ringPublishAttemptStages[i] = ringPublishStages[i] + ".attempt";
                this.ringPublishWaitStages[i] = ringPublishStages[i] + ".wait";
                this.envelopeStages[i] = flushSlot + ".envelope_encode";
                this.dispatchOfferStages[i] = flushSlot + ".dispatch_offer";
                this.dispatchAttemptStages[i] = dispatchOfferStages[i] + ".attempt";
                this.dispatchWaitStages[i] = dispatchOfferStages[i] + ".wait";
            }
        }

        @Override
        public void run() {
            IdleStrategy idle = AeronIdleStrategies.create();
            if (orderTracing) {
                runOrderConsumer(idle);
            } else {
                runAccountConsumer(idle);
            }
        }

        /**
         * Order 入口仍按“先 Freeze-Ack、后 Submit”的优先级轮询，每个入口最多 500 个
         * fragment；两个入口都是先占位、占位失败跳过本轮该入口消费、拉取后按实际消费条数
         * 返还超占位：
         * <ul>
         *   <li>Freeze-Ack 入口：先占位 settle 水位
         *       {@value #SETTLE_WATERMARK_RESERVE_RECORDS} 条；消费的每条 FREEZE_ACK 净扣
         *       settle 水位。</li>
         *   <li>Submit 入口：需要同时占位 freeze 水位
         *       {@value #FREEZE_WATERMARK_RESERVE_RECORDS} 条与 settle 水位
         *       {@value #SETTLE_WATERMARK_RESERVE_RECORDS} 条，任一占位失败都回滚另一占位并
         *       跳过本轮 submit 消费；消费的 newOrder 净扣 freeze 水位、cancelOrder 净扣
         *       settle 水位。</li>
         * </ul>
         * decode 后按目标 Slot 与消息类型装入 insert/update 累加列表；任一列表
         * 达到 {@value OrderSlotBatchCodec#MAX_RECORDS} 条立即取本 Slot WAL 序列号、写 Ring
         * 并投送到对应的单 lane 队列。未满批的尾单由 {@code orderBatchMaxWaitNanos} 兜底。
         */
        private void runOrderConsumer(IdleStrategy idle) {
            // 两个入口各自使用独立 assembler，避免一条流上的分片在另一条流的 poll 中被拼接。
            FragmentAssembler priorityAssembler =
                    new FragmentAssembler(orderFragmentHandler(true));
            FragmentAssembler secondaryAssembler =
                    new FragmentAssembler(orderFragmentHandler(false));
            try {
                while (running) {
                    // 每轮 poll/handle/flush 都在读锁内完成；重启申请持写锁等待本轮收口，
                    // 随后关闸，保证返回的 consumed 快照不会在本轮结束后继续推进。
                    upstreamMessageGate.readLock().lock();
                    if (!upstreamMessagesRunning) {
                        upstreamMessageGate.readLock().unlock();
                        LockSupport.parkNanos(UPSTREAM_PAUSED_POLL_NANOS);
                        continue;
                    }
                    try {
                        int fragments = 0;
                        long busyStart = System.nanoTime();
                        try {
                            int settleReserve = SETTLE_WATERMARK_RESERVE_RECORDS;
                            int freezeReserve = FREEZE_WATERMARK_RESERVE_RECORDS;
                            int freezeAckFragments = 0;
                            if (!tryReserveWatermark(settleWatermark, settleReserve)) {
                                stats.recordFreezeAckPollSkipped();
                            } else {
                                pollFreezeAckRecords = 0;
                                try {
                                    long freezeAckStart = System.nanoTime();
                                    freezeAckFragments = priorityPoller.poll(
                                            priorityAssembler, ORDER_POLL_FRAGMENTS);
                                    long freezeAckEnd = System.nanoTime();
                                    stats.recordPollFreezeAck(
                                            freezeAckEnd - freezeAckStart, freezeAckFragments);
                                } finally {
                                    // 没有消息或不足 10,000 条：返还超占位数。
                                    refundWatermark(settleWatermark, settleReserve,
                                            pollFreezeAckRecords);
                                }
                            }
                            int submitFragments = 0;
                            if (!tryReserveWatermark(freezeWatermark, freezeReserve)) {
                                stats.recordSubmitPollSkipped();
                            } else if (!tryReserveWatermark(settleWatermark, settleReserve)) {
                                // settle 占位失败：回滚已占用的 freeze 占位，跳过本轮 submit 消费。
                                refundWatermark(freezeWatermark, freezeReserve, 0);
                                stats.recordSubmitSettlePollSkipped();
                            } else {
                                pollSubmitNewOrderRecords = 0;
                                pollSubmitCancelRecords = 0;
                                try {
                                    long submitStart = System.nanoTime();
                                    submitFragments = secondaryPoller.poll(
                                            secondaryAssembler, ORDER_POLL_FRAGMENTS);
                                    long submitEnd = System.nanoTime();
                                    stats.recordPollSubmit(
                                            submitEnd - submitStart, submitFragments);
                                } finally {
                                    // newOrder 净扣 freeze 水位，cancelOrder 净扣 settle 水位；
                                    // 未消费部分（含另一类消息）按超占位返还回去。
                                    refundWatermark(freezeWatermark, freezeReserve,
                                            pollSubmitNewOrderRecords);
                                    refundWatermark(settleWatermark, settleReserve,
                                            pollSubmitCancelRecords);
                                }
                            }
                            fragments = freezeAckFragments + submitFragments;
                            boolean emptyPoll = fragments == 0;
                            if (emptyPoll) {
                                // 取不到消息：取消凑批等待，已有尾批立即刷新。
                                orderBatchWaitNanos = 0L;
                            }
                            long flushDueStart = System.nanoTime();
                            flushDueOrderBatches(flushDueStart);
                            if (emptyPoll) {
                                // 空轮询刷新尾批后仍将下一批等待置 0，下一条到达消息直接提交。
                                orderBatchWaitNanos = 0L;
                            }
                            long flushDueEnd = System.nanoTime();
                            stats.recordFlushDue(flushDueEnd - flushDueStart);
                            stats.recordLoopIteration(fragments);
                        } catch (RuntimeException e) {
                            errors.incrementAndGet();
                            LOG.log(Level.ERROR, "WAL " + kind.directoryName()
                                    + " consumer failed while routing/publishing/distributing message", e);
                            break;
                        }
                        stats.recordBusy(System.nanoTime() - busyStart);
                        long idleStart = System.nanoTime();
                        idle.idle(fragments);
                        stats.recordIdle(System.nanoTime() - idleStart);
                        stats.flush();
                    } finally {
                        upstreamMessageGate.readLock().unlock();
                    }
                }
            } finally {
                stats.flush();
            }
            forceOperations = true;
            try {
                flushAllOrderBatches();
            } catch (RuntimeException e) {
                errors.incrementAndGet();
                LOG.log(Level.ERROR, "WAL " + kind.directoryName()
                        + " consumer failed to flush pending batches on shutdown", e);
            } finally {
                stats.flush();
            }
        }

        private String statsJson() {
            return stats.json(
                    consumed.get(), distributed.get(), WalService.this.orderPersisted(),
                    errors.get(), WalService.this.freezeWatermark(),
                    WalService.this.freezeAckWatermark(), WalService.this.settleWatermark());
        }

        private String accountStatsJson() {
            return accountStats.json(
                    consumed.get(), distributed.get(), WalService.this.accountPersisted(),
                    errors.get(), WalService.this.freezeWatermark(),
                    WalService.this.freezeAckWatermark(), WalService.this.settleWatermark());
        }

        /**
         * @param freezeAckStream 是否来自 order-freeze-ack-wal（3001）；只有该流上的
         *                        FREEZE_ACK 才把水位加回
         */
        private FragmentHandler orderFragmentHandler(boolean freezeAckStream) {
            return (buffer, offset, length, header) -> {
                if (length <= 0 || !running) {
                    return;
                }
                TraceScope message = Trace.rootSampled(messageStage);
                try (message) {
                    long copyStart = System.nanoTime();
                    byte[] payload = new byte[length];
                    try (TraceScope copy = Trace.open(copyStage)) {
                        buffer.getBytes(offset, payload);
                    }
                    long copyEnd = System.nanoTime();
                    handleOrderPayload(payload, freezeAckStream, copyStart, copyEnd);
                }
            };
        }

        private void handleOrderPayload(
                byte[] payload, boolean freezeAckStream,
                long copyStartNanos, long copyEndNanos) {
            if (freezeAckStream && FreezeAckBatchRecordCodec.isRecord(payload)) {
                // Account Slot 返回的 freeze-ack 批次记录：只回补 freeze-ack 水位，不路由到 Order Slot。
                handleFreezeAckBatchRecord(payload);
                return;
            }
            // WAL 分发只需要类型与 symbolId：两条入口流上的三种消息都共享固定 29 字节路由头
            // （偏移 0 类型、偏移 25 的 4 字节大端 symbolId），直接读原始 payload 即可，
            // 不再做 OrderIngressCodec.decode 全量解析（不分配 DataInputStream/Message/OrderRequest/String）。
            byte type;
            int symbolId;
            try (TraceScope route = Trace.open(routeStage)) {
                try (TraceScope decode = Trace.open(routeDecodeStage)) {
                    type = OrderIngressCodec.type(payload);
                    symbolId = OrderIngressCodec.symbolId(payload);
                }
            }
            long headerEndNanos = System.nanoTime();
            if (freezeAckStream && type == OrderIngressCodec.TYPE_FREEZE_ACK) {
                // 消费的 FREEZE_ACK 计入 settle 水位占位的实际消费条数；
                // freeze-ack 水位改由 Account Slot 的批次记录回补，不再逐条加回。
                pollFreezeAckRecords++;
            }
            if (!freezeAckStream && type == OrderIngressCodec.TYPE_NEW_ORDER) {
                // 从 order-submit-wal 消费一条新单：由 submit 前的 freeze 水位占位净扣 1 条。
                pollSubmitNewOrderRecords++;
                // 订单号随 WAL 序列自增分配：Gateway 只写 0 占位，这里在写盘/分发前原地赋号。
                OrderIngressCodec.writeNewOrderOrderId(payload, nextOrderId());
            }
            if (!freezeAckStream && type == OrderIngressCodec.TYPE_CANCEL) {
                // 消费的 cancel order 会进入 update 线程并产出到 account-settle-wal，占用 settle 水位。
                pollSubmitCancelRecords++;
            }
            int slot;
            try (TraceScope slotScope = Trace.open(routeSlotStage)) {
                slot = SlotRouter.orderSlotByPair(symbolId, topology.orderSlotCount());
            }
            OrderSlotBatchCodec.Lane lane = switch (type) {
                case OrderIngressCodec.TYPE_NEW_ORDER -> OrderSlotBatchCodec.Lane.INSERT;
                case OrderIngressCodec.TYPE_CANCEL,
                        OrderIngressCodec.TYPE_FREEZE_ACK -> OrderSlotBatchCodec.Lane.UPDATE;
                default -> throw new IllegalArgumentException(
                        "unknown order ingress type: " + type);
            };
            if (stats != null) {
                switch (type) {
                    case OrderIngressCodec.TYPE_NEW_ORDER -> stats.recordNewOrder();
                    case OrderIngressCodec.TYPE_CANCEL -> stats.recordCancel();
                    case OrderIngressCodec.TYPE_FREEZE_ACK -> stats.recordFreezeAck();
                    default -> {
                        // type 已由 OrderIngressCodec.type 校验
                    }
                }
            }
            PendingBatch pending = lane == OrderSlotBatchCodec.Lane.INSERT
                    ? orderInsertPending[slot] : orderUpdatePending[slot];
            pending.add(payload, System.nanoTime());
            long routeEndNanos = System.nanoTime();
            if (stats != null) {
                stats.recordIngress(
                        lane, routeEndNanos - copyStartNanos, copyEndNanos - copyStartNanos,
                        headerEndNanos - copyEndNanos, routeEndNanos - headerEndNanos);
            }
            if (pending.size() >= OrderSlotBatchCodec.MAX_RECORDS) {
                flushOrderLane(slot, lane, pending);
            }
        }

        /**
         * 处理 Account Slot 在 order-freeze-ack-wal 上产出的 freeze-ack 批次记录：不路由到
         * Order Slot；仅按记录中的消费消息数原子回补 freeze-ack 水位（本批没有 FREEZE_ACK
         * 消息时同样回补）。
         */
        private void handleFreezeAckBatchRecord(byte[] payload) {
            FreezeAckBatchRecordCodec.Record record = FreezeAckBatchRecordCodec.decode(payload);
            List<WalOrderAppliedProgress> applied =
                    new ArrayList<>(record.orderApplied().size());
            for (FreezeAckBatchRecordCodec.OrderApplied item : record.orderApplied()) {
                applied.add(new WalOrderAppliedProgress(
                        item.orderSlot(),
                        item.orderInsertAppliedSeq(),
                        item.orderUpdateAppliedSeq()));
            }
            consumedTracker.recordFarc(record.slot(), record.sequence(), applied);
            // consumedCount=0 是重启回放产出的水位中性标记：只记控制记录次数，不回补水位。
            if (record.consumedCount() > 0) {
                freezeAckWatermark.addAndGet(record.consumedCount());
            }
            if (stats != null) {
                stats.recordFreezeAckBatchRecord(record.consumedCount());
            }
        }

        /**
         * Account 入口保持原来的聚批、定时 flush 路径：每轮先 poll account-settle-wal，
         * 再 poll account-freeze-wal。account-settle-wal 不受 freeze-ack 水位门控，始终
         * 轮询，消费的 Account 命令按条数从 freeze-ack 水位净扣；account-freeze-wal
         * poll 前先从 freeze-ack 水位原子占位
         * {@value #FREEZE_ACK_WATERMARK_RESERVE_RECORDS} 条，占位失败跳过该入口本轮消费，
         * 占位成功后按实际消费的 Account 命令条数返还超占位（settle/freeze 批次记录等控制
         * 消息不计入）。Account Slot 处理完入站批次后返回的 freeze-ack 批次记录（3001）
         * 由 wal-order-consumer 消费并回补该水位。
         */
        private void runAccountConsumer(IdleStrategy idle) {
            ControlledFragmentHandler settleHandler = (buffer, offset, length, header) -> {
                if (length <= 0 || !running) {
                    return ControlledFragmentHandler.Action.CONTINUE;
                }
                long copyStart = System.nanoTime();
                byte[] payload = accountPayloadBuffer(length);
                buffer.getBytes(offset, payload, 0, length);
                long dispatchStart = System.nanoTime();
                accountStats.recordMessageCopy(dispatchStart - copyStart);
                handleAccountPayload(payload, length, false);
                accountStats.recordMessageDispatch(System.nanoTime() - dispatchStart);
                pollSettleMessages++;
                return pollSettleMessages >= POLL_MAX_BATCHES
                        ? ControlledFragmentHandler.Action.BREAK
                        : ControlledFragmentHandler.Action.CONTINUE;
            };
            ControlledFragmentHandler freezeHandler = (buffer, offset, length, header) -> {
                if (length <= 0 || !running) {
                    return ControlledFragmentHandler.Action.CONTINUE;
                }
                long copyStart = System.nanoTime();
                byte[] payload = accountPayloadBuffer(length);
                buffer.getBytes(offset, payload, 0, length);
                long dispatchStart = System.nanoTime();
                accountStats.recordMessageCopy(dispatchStart - copyStart);
                handleAccountPayload(payload, length, true);
                accountStats.recordMessageDispatch(System.nanoTime() - dispatchStart);
                pollFreezeMessages++;
                return pollFreezeMessages >= POLL_MAX_BATCHES
                        ? ControlledFragmentHandler.Action.BREAK
                        : ControlledFragmentHandler.Action.CONTINUE;
            };
            // AccountCommandBatchCodec 批次（每批最多 1000 条原始命令）和下游 SlotWalEnvelope
            // 一样，可能超过 Aeron 单条消息上限被拆成多个 fragment；必须重组完整消息后，
            // 才能检测批次魔数/解码。单条旧命令经同一 assembler 仍是一帧消息。
            // 两条入口各用独立 assembler：既避免一条流的分片在另一条流的 poll 中错拼，
            // 也用于区分冻结命令（account-freeze-wal）与解冻/结算命令（account-settle-wal）。
            // ControlledFragmentAssembler 对每条完整消息回调一次；处理器按完整消息计数，
            // 满 POLL_MAX_BATCHES 条（≤10×1000=10,000 条命令）返回 BREAK 结束本轮
            // controlledPoll（位置已推进，消息不丢），不依赖 fragment 数与批次大小的换算。
            ControlledFragmentAssembler settleAssembler =
                    new ControlledFragmentAssembler(settleHandler);
            ControlledFragmentAssembler freezeAssembler =
                    new ControlledFragmentAssembler(freezeHandler);
            try {
                while (running) {
                    upstreamMessageGate.readLock().lock();
                    if (!upstreamMessagesRunning) {
                        upstreamMessageGate.readLock().unlock();
                        LockSupport.parkNanos(UPSTREAM_PAUSED_POLL_NANOS);
                        continue;
                    }
                    try {
                        int fragments = 0;
                        long busyStart = System.nanoTime();
                        try {
                            int reserve = FREEZE_ACK_WATERMARK_RESERVE_RECORDS;
                            // account-settle-wal 的消费不受 freeze-ack 水位门控：settle 命令与
                            // SBRC 回补记录必须持续可消费；消费的 Account 命令仍按条数净扣
                            // freeze-ack 水位，由 Account Slot 的 FARC 批次记录回补。
                            int settleFragments = 0;
                            pollSettleCommandRecords = 0;
                            pollSettleMessages = 0;
                            try {
                                long settleStart = System.nanoTime();
                                settleFragments = priorityControlledPoller.controlledPoll(
                                        settleAssembler, POLL_FRAGMENTS);
                                long settleEnd = System.nanoTime();
                                accountStats.recordPollSettle(
                                        settleEnd - settleStart, settleFragments);
                            } finally {
                                if (pollSettleCommandRecords != 0) {
                                    freezeAckWatermark.addAndGet(-pollSettleCommandRecords);
                                }
                            }
                            int freezeFragments = 0;
                            if (!tryReserveWatermark(freezeAckWatermark, reserve)) {
                                accountStats.recordFreezePollSkipped();
                            } else {
                                pollFreezeCommandRecords = 0;
                                pollFreezeMessages = 0;
                                try {
                                    long freezeStart = System.nanoTime();
                                    freezeFragments = secondaryControlledPoller.controlledPoll(
                                            freezeAssembler, FREEZE_POLL_FRAGMENTS);
                                    long freezeEnd = System.nanoTime();
                                    accountStats.recordPollFreeze(
                                            freezeEnd - freezeStart, freezeFragments);
                                } finally {
                                    refundWatermark(freezeAckWatermark, reserve,
                                            pollFreezeCommandRecords);
                                }
                            }
                            fragments = settleFragments + freezeFragments;
                            long flushDueStart = System.nanoTime();
                            // Account 入口以“本轮已处理的完整输入批次”为一组：把所有目标
                            // Slot 的 pending（包括尚未满 1000 条的尾批）都写成 WAL 批次，
                            // 再用一条全局 commit 记录提交这些 Slot 边界，最后才分发下游。
                            flushAllBatches();
                            commitAndDispatchAccountOutputs();
                            long flushDueEnd = System.nanoTime();
                            accountStats.recordFlushDue(flushDueEnd - flushDueStart);
                            accountStats.recordLoopIteration(fragments);
                        } catch (RuntimeException e) {
                            errors.incrementAndGet();
                            LOG.log(Level.ERROR, "WAL " + kind.directoryName()
                                    + " consumer failed while routing/publishing/distributing message", e);
                            break;
                        }
                        accountStats.recordBusy(System.nanoTime() - busyStart);
                        long idleStart = System.nanoTime();
                        idle.idle(fragments);
                        accountStats.recordIdle(System.nanoTime() - idleStart);
                        accountStats.flush();
                    } finally {
                        upstreamMessageGate.readLock().unlock();
                    }
                }
            } finally {
                accountStats.flush();
            }
            // 关停前把尚未满批的记录按当前条数提交，避免最后一批消息只停留在 WAL 进程内存中。
            forceOperations = true;
            try {
                flushAllBatches();
                commitAndDispatchAccountOutputs();
            } catch (RuntimeException e) {
                errors.incrementAndGet();
                LOG.log(Level.ERROR, "WAL " + kind.directoryName()
                        + " consumer failed to flush pending batches on shutdown", e);
            } finally {
                accountStats.flush();
            }
        }

        /** 取长度足够的入站 payload 复用缓冲；异常超长帧按需扩容。 */
        private byte[] accountPayloadBuffer(int length) {
            byte[] buffer = accountPayloadBuffer;
            if (length > buffer.length) {
                buffer = new byte[Math.max(length, AccountCommandBatchCodec.MAX_ENVELOPE_LENGTH)];
                accountPayloadBuffer = buffer;
            }
            return buffer;
        }

        /**
         * 处理一条完整的 Account 入口消息（批次信封、settle/freeze 批次记录或旧单条命令）。
         * 只读取 {@code payload[0, length)}，复用入站缓冲与批次视图，不按命令或批次分配对象。
         *
         * @param freezeWal 是否来自 account-freeze-wal；仅用于识别该流上的 freeze 批次记录并区分路由
         */
        private void handleAccountPayload(byte[] payload, int length, boolean freezeWal) {
            if (!freezeWal && SettleBatchRecordCodec.isRecord(payload, length)) {
                handleSettleBatchRecord(payload, length);
                return;
            }
            if (freezeWal && FreezeBatchRecordCodec.isRecord(payload, length)) {
                handleFreezeBatchRecord(payload, length);
                return;
            }
            if (AccountCommandBatchCodec.isBatch(payload, length)) {
                long decodeStart = System.nanoTime();
                AccountCommandBatchCodec.DecodedView view =
                        accountBatchView.decode(payload, length);
                accountStats.recordBatchDecode(System.nanoTime() - decodeStart);
                int count = view.count();
                int sourceOrderSlot = view.sourceOrderSlot();
                OrderSlotBatchCodec.Lane sourceLane = view.sourceLane();
                long sourceSequence = view.sourceSequence();
                for (int i = 0; i < count; i++) {
                    handleCommand(
                            payload, view.offset(i), view.length(i), freezeWal,
                            sourceOrderSlot, sourceLane, sourceSequence);
                    if (freezeWal) {
                        pollFreezeCommandRecords++;
                    } else {
                        pollSettleCommandRecords++;
                    }
                }
                return;
            }
            // 兼容旧版本生产者/Admin 直接发送的单条 Account 命令。
            handleCommand(payload, 0, length, freezeWal, 0, null, 0L);
            if (freezeWal) {
                pollFreezeCommandRecords++;
            } else {
                pollSettleCommandRecords++;
            }
        }

        /**
         * 处理 Order update 线程在 account-settle-wal 上产出的 settle 批次记录：不路由到
         * Account Slot、不写 Account WAL；仅按记录中的消费消息数原子回补 settle 水位
         * （本批没有结算命令时同样回补）。
         */
        private void handleSettleBatchRecord(byte[] payload, int length) {
            long startedNanos = accountStats != null ? System.nanoTime() : 0L;
            SettleBatchRecordCodec.Record record = SettleBatchRecordCodec.decode(payload, length);
            // consumedCount=0 是重启回放产出的水位中性标记：不增加 settle 水位。
            if (record.consumedCount() > 0) {
                settleWatermark.addAndGet(record.consumedCount());
            }
            if (accountStats != null) {
                accountStats.recordSettleBatchRecord(record.consumedCount());
                accountStats.recordBatchWatermark(System.nanoTime() - startedNanos);
            }
        }

        /**
         * 处理 Order insert 线程在 account-freeze-wal 上产出的 freeze 批次记录：不路由到
         * Account Slot、不写 Account WAL；仅按记录中的消费消息数原子回补 freeze 水位
         * （本批没有冻结命令时同样回补）。
         */
        private void handleFreezeBatchRecord(byte[] payload, int length) {
            long startedNanos = accountStats != null ? System.nanoTime() : 0L;
            FreezeBatchRecordCodec.Record record = FreezeBatchRecordCodec.decode(payload, length);
            // consumedCount=0 是重启回放产出的水位中性标记：不增加 freeze 水位。
            if (record.consumedCount() > 0) {
                freezeWatermark.addAndGet(record.consumedCount());
            }
            if (accountStats != null) {
                accountStats.recordFreezeBatchRecord(record.consumedCount());
                accountStats.recordBatchWatermark(System.nanoTime() - startedNanos);
            }
        }

        /**
         * 路由一条原始 Account 命令到目标 Slot 的待提交批次。所有命令按条数计入对应入口
         * 本轮消费数，供 poll 结束后返还 freeze-ack 水位超占位。
         */
        private void handleCommand(
                byte[] sourceBytes, int sourceOffset, int sourceLength, boolean freezeWal,
                int sourceOrderSlot, OrderSlotBatchCodec.Lane sourceLane, long sourceSequence) {
            boolean sampled = accountStats != null && accountStats.sampleIngress();
            long startedNanos = accountStats != null ? System.nanoTime() : 0L;
            int slot;
            long headerEndNanos = 0L;
            try (TraceScope route = Trace.open(routeStage)) {
                // WAL 只需要类型与 userId 做路由/水位维护：直接读轻量路由头切片，不做全量
                // AccountCommandCodec.decode（避免逐条构造 Command 对象）；完整解码与校验
                // 由 Account Slot 消费时执行。
                byte type = AccountCommandCodec.type(sourceBytes, sourceOffset, sourceLength);
                long userId = AccountCommandCodec.userId(sourceBytes, sourceOffset, sourceLength);
                if (sampled) {
                    headerEndNanos = System.nanoTime();
                }
                slot = SlotRouter.accountSlotByUser(userId, topology.accountSlotCount());
                if (accountStats != null) {
                    accountStats.recordCommand(type);
                }
            }
            AccountPendingBatch batch = pendingBatches[slot];
            long queuedAtNanos = System.nanoTime();
            batch.add(
                    sourceBytes, sourceOffset, sourceLength, queuedAtNanos,
                    sourceOrderSlot, sourceLane, sourceSequence);
            long routeEndNanos = System.nanoTime();
            if (accountStats != null) {
                accountStats.recordIngress(routeEndNanos - startedNanos);
                if (sampled) {
                    accountStats.recordIngressBreakdown(
                            headerEndNanos - startedNanos,
                            queuedAtNanos - headerEndNanos,
                            routeEndNanos - queuedAtNanos);
                }
            }
            if (batch.size() >= batchRecords) {
                flush(slot);
            }
        }

        private void flushAllBatches() {
            for (int slot = 0; slot < pendingBatches.length; slot++) {
                if (!pendingBatches[slot].isEmpty()) {
                    flush(slot);
                }
            }
        }

        /**
         * 把本轮 Account 输入扇出的全部目标 Slot 边界作为一次全局事务提交。所有目标 WAL
         * 批次已 publish 到 WAL Ring；commitProgress 把整组边界发布到 tracker 的 Disruptor
         * 队列即返回，不等待 consumed.commit 写入或 force。随后清空 pending 并逐个 distribute
         * （分发幂等由下游/恢复负责）；tracker 线程会把同批到达的多个事件合并写一条全量快照。
         */
        private void commitAndDispatchAccountOutputs() {
            if (pendingAccountProgress.isEmpty() && pendingAccountDispatches.isEmpty()) {
                return;
            }
            List<WalConsumedProgress> updates =
                    new ArrayList<>(pendingAccountProgress.size());
            for (Map.Entry<Integer, Long> entry : pendingAccountProgress.entrySet()) {
                updates.add(new WalConsumedProgress(
                        entry.getKey(), WalConsumedMsgType.ACCOUNT, entry.getValue()));
            }
            updates.sort(WalConsumedProgress.ORDER);
            if (!updates.isEmpty()) {
                consumedTracker.commitProgress(updates);
            }
            List<AccountDispatch> dispatches = List.copyOf(pendingAccountDispatches);
            pendingAccountDispatches.clear();
            pendingAccountProgress.clear();
            for (int i = 0; i < dispatches.size(); i++) {
                AccountDispatch dispatch = dispatches.get(i);
                try {
                    distribute(dispatch.slot(), dispatch.batchSequence(),
                            dispatch.batch(), dispatch.sources());
                } catch (RuntimeException | Error e) {
                    // 当前分发已在 distribute 的 finally 释放分发引用；未执行到的分发也要
                    // 释放分发引用，writer 释放自己的引用后缓冲即可回池。
                    for (int j = i + 1; j < dispatches.size(); j++) {
                        dispatches.get(j).batch().release();
                    }
                    throw e;
                }
            }
        }

        /**
         * 未满 1000 条的 insert/update 列表在超过当前自适应等待时长后按当前条数兜底提交。
         */
        private void flushDueOrderBatches(long nowNanos) {
            for (int slot = 0; slot < rings.length; slot++) {
                flushOrderLaneIfDue(
                        slot, OrderSlotBatchCodec.Lane.INSERT, orderInsertPending[slot], nowNanos);
                flushOrderLaneIfDue(
                        slot, OrderSlotBatchCodec.Lane.UPDATE, orderUpdatePending[slot], nowNanos);
            }
        }

        private void flushOrderLaneIfDue(
                int slot,
                OrderSlotBatchCodec.Lane lane,
                PendingBatch pending,
                long nowNanos) {
            if (!pending.isEmpty()
                    && nowNanos - pending.firstQueuedNanos() >= orderBatchWaitNanos) {
                flushOrderLane(slot, lane, pending);
            }
        }

        private void flushAllOrderBatches() {
            for (int slot = 0; slot < rings.length; slot++) {
                PendingBatch insert = orderInsertPending[slot];
                if (!insert.isEmpty()) {
                    flushOrderLane(slot, OrderSlotBatchCodec.Lane.INSERT, insert);
                }
                PendingBatch update = orderUpdatePending[slot];
                if (!update.isEmpty()) {
                    flushOrderLane(slot, OrderSlotBatchCodec.Lane.UPDATE, update);
                }
            }
        }

        /**
         * 取出 PendingBatch 当前列表投送，返回后清空并放回原 ArrayList 复用（含已扩容容量），
         * 避免每批 new ArrayList&lt;&gt;(batchRecords) 及后续扩容分配。单消费线程内同步执行，
         * flushOrderLane 完成编码/发布前不会再有 add 进入该 PendingBatch。
         */
        private void flushOrderLane(
                int slot, OrderSlotBatchCodec.Lane lane, PendingBatch pending) {
            List<byte[]> payloads = pending.take();
            try {
                flushOrderLane(slot, lane, payloads);
            } finally {
                pending.recycle(payloads);
            }
        }

        /**
         * 投送一个单 lane 批次。只为本次要投送的批次记录分配一个当前 Slot 的 WAL 批次序列号，
         * 先把同一 payload 列表按该批次序列号发布到 Slot Ring（WAL 文件写盘顺序），再把带同样
         * 批次序列号的 {@link OrderSlotBatchCodec.Batch} 投到该 lane 的队列。两条 lane 共用
         * {@code sequences[slot]}，取号与 Ring 发布在同一消费线程串行执行，因此 WAL 文件中
         * 批次的先后次序与投递批次的先后次序、批次序列号均一致。
         */
        private void flushOrderLane(
                int slot, OrderSlotBatchCodec.Lane lane, List<byte[]> payloads) {
            long flushStartNanos = stats != null ? System.nanoTime() : 0L;
            TraceScope scope = openFlushScope();
            try (scope) {
                int recordCount = payloads.size();
                if (recordCount < 1 || recordCount > OrderSlotBatchCodec.MAX_RECORDS) {
                    throw new IllegalStateException("invalid order " + lane + " batch size: "
                            + recordCount + ", slot=" + slot);
                }
                // 每次提交批次前，按本批记录数/100 ms 计算下一批自适应等待时长（上限 10ms）。
                orderBatchWaitNanos = adaptiveOrderBatchWaitNanos(
                        recordCount, orderBatchMaxWaitNanos);
                long assignStartNanos = stats != null ? System.nanoTime() : 0L;
                long batchSequence = sequences[slot].incrementAndGet();

                // 一个批次记录只分配一个 sequence；批次记录与下游 OrderSlotBatchCodec
                // 使用同一个批次序列号，批内记录不再逐条编号。
                if (stats != null) {
                    stats.recordFlushAssign(lane, System.nanoTime() - assignStartNanos);
                }
                WalBatchRecord batch = WalBatchRecord.of(
                        batchSequence,
                        slot,
                        lane == OrderSlotBatchCodec.Lane.INSERT
                                ? WalBatchRecord.TypeSource.ORDER_INSERT
                                : WalBatchRecord.TypeSource.ORDER_UPDATE,
                        payloads);
                if (!publishToRing(slot, batch, lane, stats)) {
                    throw new IllegalStateException("WAL " + kind.directoryName()
                            + " slot " + slot + " " + lane + " failed to publish batch, "
                            + "batchSequence=" + batchSequence
                            + ", records=" + recordCount);
                }
                // 单 lane 的 Order 输出不跨 Slot 扇出：该批已进入 WAL 队列（集群 WAL 服务
                // 接受即持久化）后，把全局进度发布到 tracker 队列即视为提交成功，不等待 force。
                consumedTracker.commitProgress(batch);
                consumed.addAndGet(recordCount);
                if (stats != null) {
                    stats.recordFlushBatch(lane, recordCount);
                }

                byte[] envelope;
                int envelopeLength;
                long encodeStartNanos = stats != null ? System.nanoTime() : 0L;
                try (TraceScope ignoredEnvelope = Trace.open(envelopeStages[slot])) {
                    int required = OrderSlotBatchCodec.encodedPayloadsLength(
                            slot, lane, batchSequence, payloads);
                    envelope = envelopeBuffer(required);
                    envelopeLength = OrderSlotBatchCodec.encodePayloadsInto(
                            slot, lane, batchSequence, payloads, envelope);
                }
                if (stats != null) {
                    stats.recordEncode(lane, System.nanoTime() - encodeStartNanos);
                    stats.recordEnvelopeBytes(lane, envelopeLength);
                }
                Publication publication = lane == OrderSlotBatchCodec.Lane.INSERT
                        ? orderInsertPublications[slot] : orderUpdatePublications[slot];
                boolean offered;
                try (TraceScope ignoredOffer = Trace.open(dispatchOfferStages[slot])) {
                    offered = offer(publication, envelope, envelopeLength, slot, lane, stats);
                }
                if (!offered) {
                    if (running || forceOperations) {
                        throw new IllegalStateException("WAL " + kind.directoryName()
                                + " slot " + slot + " " + lane + " failed to distribute batch, "
                                + "records=" + recordCount);
                    }
                    if (stats != null) {
                        stats.recordFlushTotal(lane, System.nanoTime() - flushStartNanos);
                    }
                    return;
                }
                consumedTracker.recordOrderDistributed(slot, batchSequence);
                distributed.addAndGet(recordCount);
                if (stats != null) {
                    stats.recordFlushTotal(lane, System.nanoTime() - flushStartNanos);
                }
            }
        }

        private void flush(int slot) {
            TraceScope scope = openFlushScope();
            try (scope) {
                AccountPendingBatch pending = pendingBatches[slot];
                if (pending.isEmpty()) {
                    return;
                }
                List<SlotWalEnvelope.SourceProgress> sources = pending.sources();
                WalBatchPayload payload = pending.handOff();
                long flushStartNanos = accountStats != null ? System.nanoTime() : 0L;
                boolean published = false;
                boolean dispatchQueued = false;
                try {
                    int recordCount = payload.count();
                    long assignStartNanos = accountStats != null ? System.nanoTime() : 0L;
                    long batchSequence = sequences[slot].incrementAndGet();
                    if (accountStats != null) {
                        accountStats.recordFlushAssign(System.nanoTime() - assignStartNanos);
                    }
                    WalBatchRecord batch = WalBatchRecord.ofPayload(
                            batchSequence,
                            slot,
                            WalBatchRecord.TypeSource.ACCOUNT,
                            payload);
                    long ringStartNanos = accountStats != null ? System.nanoTime() : 0L;
                    published = publishToRing(slot, batch, null, null);
                    if (accountStats != null) {
                        accountStats.recordRingPublishTotal(
                                System.nanoTime() - ringStartNanos);
                    }
                    if (!published) {
                        throw new IllegalStateException("WAL " + kind.directoryName()
                                + " slot " + slot + " failed to publish batch, batchSequence="
                                + batchSequence + ", records=" + recordCount);
                    }
                    // 先暂存进度与分发载荷；本轮所有目标 Slot 的 WAL 批次都发出后，由
                    // commitAndDispatchAccountOutputs 用一条全局 commit 一次提交多个 Slot。
                    pendingAccountProgress.merge(slot, batchSequence, Math::max);
                    pendingAccountDispatches.add(new AccountDispatch(
                            slot, batchSequence, batch, sources));
                    dispatchQueued = true;
                    consumed.addAndGet(recordCount);
                    if (accountStats != null) {
                        accountStats.recordFlushBatch(recordCount);
                    }
                } catch (RuntimeException | Error e) {
                    if (!published) {
                        // 尚未进入 Ring：writer 与分发两个引用都未消费，直接归还池。
                        payload.release();
                        payload.release();
                    } else if (!dispatchQueued) {
                        // 已进入 Ring（writer 会释放自己的引用），仅释放未入队的分发引用。
                        payload.release();
                    }
                    throw e;
                } finally {
                    if (accountStats != null) {
                        accountStats.recordFlushTotal(System.nanoTime() - flushStartNanos);
                    }
                }
            }
        }

        private TraceScope openFlushScope() {
            if (!orderTracing || !Trace.enabled()) {
                return TraceScope.NOOP;
            }
            return Trace.isActive() ? Trace.open(flushStage) : Trace.root(flushStage);
        }

        private boolean publishToRing(
                int slot, WalBatchRecord batch,
                OrderSlotBatchCodec.Lane lane, OrderWalConsumerStats orderStats) {
            WalSlotRing ring = rings[slot];
            long publishStartNanos = orderStats != null ? System.nanoTime() : 0L;
            try (TraceScope publish = Trace.open(ringPublishStages[slot])) {
                while (running || forceOperations) {
                    if (ring.isClosed()) {
                        return false;
                    }
                    boolean accountTiming = accountStats != null;
                    long attemptStartNanos =
                            orderStats != null || accountTiming ? System.nanoTime() : 0L;
                    boolean published;
                    try (TraceScope attempt =
                            Trace.open(ringPublishAttemptStages[slot])) {
                        published = ring.tryPublishBatch(batch);
                    }
                    if (orderStats != null) {
                        orderStats.recordRingPublishAttempt(
                                lane, System.nanoTime() - attemptStartNanos);
                    } else if (accountTiming) {
                        accountStats.recordRingPublishAttempt(
                                System.nanoTime() - attemptStartNanos);
                    }
                    if (published) {
                        return true;
                    }
                    long waitStartNanos =
                            orderStats != null || accountTiming ? System.nanoTime() : 0L;
                    try (TraceScope wait = Trace.open(ringPublishWaitStages[slot])) {
                        ring.awaitSpace(10_000L);
                    }
                    if (orderStats != null) {
                        orderStats.recordRingPublishWait(
                                lane, System.nanoTime() - waitStartNanos);
                    } else if (accountTiming) {
                        accountStats.recordRingPublishWait(
                                System.nanoTime() - waitStartNanos);
                    }
                }
            } finally {
                if (orderStats != null) {
                    orderStats.recordRingPublishTotal(
                            lane, System.nanoTime() - publishStartNanos);
                }
            }
            return false;
        }

        private byte[] envelopeBuffer(int requiredLength) {
            if (requiredLength > envelopeBuffer.length) {
                envelopeBuffer = new byte[requiredLength];
            }
            return envelopeBuffer;
        }

        private void distribute(
                int slot, long batchSequence, WalBatchRecord batch,
                List<SlotWalEnvelope.SourceProgress> sources) {
            try {
                WalBatchPayload payload = batch.payload();
                if (payload == null) {
                    throw new IllegalArgumentException(
                            "account dispatch batch must carry sliced payload");
                }
                byte[] envelope;
                int envelopeLength;
                long encodeStartNanos = accountStats != null ? System.nanoTime() : 0L;
                try (TraceScope ignoredEnvelope = Trace.open(envelopeStages[slot])) {
                    int required = SlotWalEnvelope.encodedBatchLength(
                            slot, batchSequence, payload.data(), payload.offsets(),
                            payload.count(), sources);
                    envelope = envelopeBuffer(required);
                    envelopeLength = SlotWalEnvelope.encodeBatchInto(
                            slot, batchSequence, payload.data(), payload.offsets(),
                            payload.count(), sources, envelope);
                }
                if (accountStats != null) {
                    accountStats.recordEnvelopeEncode(System.nanoTime() - encodeStartNanos);
                }
                boolean offered;
                try (TraceScope ignoredOffer = Trace.open(dispatchOfferStages[slot])) {
                    offered = offer(
                            accountPublications[slot], envelope, envelopeLength, slot, null, null);
                }
                if (!offered) {
                    if (running || forceOperations) {
                        throw new IllegalStateException("WAL " + kind.directoryName()
                                + " slot " + slot + " failed to distribute batch, records="
                                + payload.count());
                    }
                    return;
                }
                consumedTracker.recordAccountDistributed(slot, batchSequence);
                distributed.addAndGet(payload.count());
            } finally {
                // 分发侧读取引用：无论 offer 成功与否都在读取完成后释放。
                batch.release();
            }
        }

        private boolean offer(
                Publication publication, byte[] payload, int payloadLength, int slot,
                OrderSlotBatchCodec.Lane lane, OrderWalConsumerStats orderStats) {
            boolean accountTiming = accountStats != null;
            UnsafeBuffer buffer;
            if (accountTiming) {
                long prepareStartNanos = System.nanoTime();
                buffer = offerBreakdown
                        ? offerProbe.bufferFor(payload) : new UnsafeBuffer(payload);
                accountStats.recordOfferPrepare(System.nanoTime() - prepareStartNanos);
            } else {
                buffer = offerBreakdown
                        ? offerProbe.bufferFor(payload) : new UnsafeBuffer(payload);
            }
            long offerStartNanos =
                    orderStats != null || accountTiming ? System.nanoTime() : 0L;
            try {
                while (running || forceOperations) {
                    long attemptStartNanos =
                            orderStats != null || accountTiming ? System.nanoTime() : 0L;
                    long result;
                    try (TraceScope ignored = Trace.open(dispatchAttemptStages[slot])) {
                        if (offerBreakdown) {
                            offerProbe.startAttempt(lane, attemptStartNanos);
                            try {
                                result = publication.offer(
                                        buffer, 0, payloadLength, offerProbe.supplier());
                            } finally {
                                offerProbe.endAttempt(System.nanoTime());
                            }
                        } else {
                            result = publication.offer(buffer, 0, payloadLength);
                        }
                    }
                    if (orderStats != null) {
                        orderStats.recordOfferAttempt(
                                lane, System.nanoTime() - attemptStartNanos);
                    } else if (accountTiming) {
                        accountStats.recordOfferAttempt(
                                System.nanoTime() - attemptStartNanos);
                    }
                    if (result >= 0L) {
                        return true;
                    }
                    if (result == Publication.CLOSED) {
                        return false;
                    }
                    long waitStartNanos =
                            orderStats != null || accountTiming ? System.nanoTime() : 0L;
                    try (TraceScope ignored = Trace.open(dispatchWaitStages[slot])) {
                        LockSupport.parkNanos(100_000L);
                    }
                    if (orderStats != null) {
                        orderStats.recordOfferWait(
                                lane, System.nanoTime() - waitStartNanos);
                    } else if (accountTiming) {
                        accountStats.recordOfferWait(
                                System.nanoTime() - waitStartNanos);
                    }
                }
                return false;
            } finally {
                if (orderStats != null) {
                    orderStats.recordOfferTotal(
                            lane, System.nanoTime() - offerStartNanos);
                } else if (accountTiming) {
                    accountStats.recordOfferTotal(System.nanoTime() - offerStartNanos);
                }
            }
        }

        /** 等待全局 commit 成功的 Account 输出分发项（持有切片批次读取引用）。 */
        private record AccountDispatch(
                int slot,
                long batchSequence,
                WalBatchRecord batch,
                List<SlotWalEnvelope.SourceProgress> sources) {
        }

        /**
         * Account consumer 的待提交批次：命令字节追加到批级连续缓冲（{@link WalBatchPayload}），
         * 不逐条分配 {@code byte[]}/列表；提交时整块交给 WAL 批次与下游分发共享，引用归零后
         * 缓冲回池复用。
         */
        private final class AccountPendingBatch {
            private WalBatchPayload payload;
            private long firstQueuedNanos;
            private long[] sourceInsert;
            private long[] sourceUpdate;

            private void add(
                    byte[] sourceBytes, int sourceOffset, int sourceLength, long nowNanos,
                    int sourceOrderSlot, OrderSlotBatchCodec.Lane sourceLane,
                    long sourceSequence) {
                WalBatchPayload target = payload;
                if (target == null) {
                    target = accountPayloadPool.acquireEmpty();
                    payload = target;
                    firstQueuedNanos = nowNanos;
                } else if (target.count() == 0) {
                    firstQueuedNanos = nowNanos;
                }
                target.append(sourceBytes, sourceOffset, sourceLength);
                if (sourceLane != null) {
                    int orderSlotCount = topology.orderSlotCount();
                    if (sourceInsert == null) {
                        sourceInsert = new long[orderSlotCount];
                        sourceUpdate = new long[orderSlotCount];
                    }
                    if (sourceOrderSlot >= 0 && sourceOrderSlot < orderSlotCount) {
                        long[] laneTarget = sourceLane == OrderSlotBatchCodec.Lane.INSERT
                                ? sourceInsert : sourceUpdate;
                        laneTarget[sourceOrderSlot] =
                                Math.max(laneTarget[sourceOrderSlot], sourceSequence);
                    }
                }
            }

            private int size() {
                return payload == null ? 0 : payload.count();
            }

            private boolean isEmpty() {
                return payload == null || payload.count() == 0;
            }

            private long firstQueuedNanos() {
                return firstQueuedNanos;
            }

            /** 取下当前已累积批次并准备下一次累积；空批次返回 null。 */
            private WalBatchPayload handOff() {
                WalBatchPayload taken = payload;
                if (taken == null || taken.count() == 0) {
                    return null;
                }
                taken.prepareHandoff();
                payload = accountPayloadPool.acquireEmpty();
                firstQueuedNanos = 0L;
                sourceInsert = null;
                sourceUpdate = null;
                return taken;
            }

            private List<SlotWalEnvelope.SourceProgress> sources() {
                if (sourceInsert == null) {
                    return List.of();
                }
                List<SlotWalEnvelope.SourceProgress> result = new ArrayList<>();
                for (int orderSlot = 0; orderSlot < sourceInsert.length; orderSlot++) {
                    if (sourceInsert[orderSlot] > 0L) {
                        result.add(new SlotWalEnvelope.SourceProgress(
                                orderSlot, OrderSlotBatchCodec.Lane.INSERT,
                                sourceInsert[orderSlot]));
                    }
                    if (sourceUpdate[orderSlot] > 0L) {
                        result.add(new SlotWalEnvelope.SourceProgress(
                                orderSlot, OrderSlotBatchCodec.Lane.UPDATE,
                                sourceUpdate[orderSlot]));
                    }
                }
                return result;
            }
        }

        /** 单个 Slot 尚未提交的批次记录。 */
        private final class PendingBatch {
            private List<byte[]> payloads;
            private long firstQueuedNanos;
            private long[] sourceInsert;
            private long[] sourceUpdate;

            PendingBatch() {
                // 预分配批次列表，后续每个批次结束后清空复用，不再每批 new ArrayList。
                this.payloads = new ArrayList<>(batchRecords);
            }

            private void add(byte[] payload, long nowNanos) {
                add(payload, nowNanos, null);
            }

            private void add(
                    byte[] payload, long nowNanos,
                    AccountCommandBatchCodec.Source source) {
                boolean wasEmpty = payloads.isEmpty();
                payloads.add(payload);
                if (wasEmpty) {
                    firstQueuedNanos = nowNanos;
                }
                if (source != null) {
                    int orderSlotCount = topology.orderSlotCount();
                    if (sourceInsert == null) {
                        sourceInsert = new long[orderSlotCount];
                        sourceUpdate = new long[orderSlotCount];
                    }
                    if (source.orderSlot() < orderSlotCount) {
                        long[] target = source.lane() == OrderSlotBatchCodec.Lane.INSERT
                                ? sourceInsert : sourceUpdate;
                        target[source.orderSlot()] =
                                Math.max(target[source.orderSlot()], source.sequence());
                    }
                }
            }

            private int size() {
                return payloads == null ? 0 : payloads.size();
            }

            private boolean isEmpty() {
                return payloads == null || payloads.isEmpty();
            }

            private long firstQueuedNanos() {
                return firstQueuedNanos;
            }

            private List<byte[]> take() {
                List<byte[]> taken = payloads;
                payloads = null;
                firstQueuedNanos = 0L;
                sourceInsert = null;
                sourceUpdate = null;
                return taken;
            }

            private void recycle(List<byte[]> taken) {
                if (taken == null) {
                    return;
                }
                taken.clear();
                if (payloads == null) {
                    payloads = taken;
                }
            }

            private List<SlotWalEnvelope.SourceProgress> sources() {
                if (sourceInsert == null) {
                    return List.of();
                }
                List<SlotWalEnvelope.SourceProgress> result = new ArrayList<>();
                for (int orderSlot = 0; orderSlot < sourceInsert.length; orderSlot++) {
                    if (sourceInsert[orderSlot] > 0L) {
                        result.add(new SlotWalEnvelope.SourceProgress(
                                orderSlot, OrderSlotBatchCodec.Lane.INSERT,
                                sourceInsert[orderSlot]));
                    }
                    if (sourceUpdate[orderSlot] > 0L) {
                        result.add(new SlotWalEnvelope.SourceProgress(
                                orderSlot, OrderSlotBatchCodec.Lane.UPDATE,
                                sourceUpdate[orderSlot]));
                    }
                }
                return result;
            }
        }

    }
}
