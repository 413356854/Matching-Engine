package com.me.snapshot;

import com.me.account.apply.AccountApplyPipeline;
import com.me.account.service.AccountBatchLock;
import com.me.account.service.AccountOperationService;
import com.me.account.service.AccountSeqWatermarks;
import com.me.account.service.AccountService;
import com.me.account.vo.AccountView;
import com.me.aeron.SeqWatermarkClient;
import com.me.kafka.FatalState;
import com.me.kafka.KafkaClientProperties;
import com.me.kafka.ModuleCommitPipeline;
import com.me.matching.service.MatchingEngine;
import com.me.matching.vo.OrderBookSnapshot;
import com.me.metrics.QueueBacklogStats;
import com.me.order.dto.OrderStateSnapshot;
import com.me.order.service.OrderSymbolLocks;
import com.me.order.service.OrderEntryLocks;
import com.me.order.service.OrderOperationService;
import com.me.order.service.OrderSeqWatermarks;
import com.me.order.service.OrderService;
import com.me.seq.protocol.ModuleId;
import com.me.snapshot.dto.AccountLinkSeqSnapshot;
import com.me.snapshot.dto.OrderLinkSeqSnapshot;
import com.me.snapshot.dto.ReplayCheckpoint;
import com.me.snapshot.dto.SnapshotBackupDetail;
import com.me.snapshot.dto.SnapshotBackupRecord;
import com.me.snapshot.dto.SnapshotFile;
import com.me.snapshot.dto.SnapshotPayload;
import com.me.snapshot.dto.SnapshotResult;
import com.me.snapshot.dto.TopicPartitionOffset;
import com.me.snapshot.entity.SnapshotBackup;
import com.me.snapshot.entity.SnapshotBackupOffset;
import com.me.snapshot.recovery.RecoveryState;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.locks.ReentrantLock;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.ListOffsetsOptions;
import org.apache.kafka.clients.admin.ListOffsetsResult;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.IsolationLevel;
import org.apache.kafka.common.KafkaFuture;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.GroupIdNotFoundException;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Service;

/**
 * 备份快照：入口锁 + committer flush + Aeron 链路水位排空 + 模块锁内复制 + 原子写文件。
 *
 * <p><b>为什么需要入口锁</b>：快照要的是一个「不再有新外部输入、内部级联已排空」的
 * 静止点。下单 / 撤单两个 Kafka 入口 consumer 在进入模块批次锁之前先拿入口锁；
 * 快照按固定顺序拿全这些入口锁后，新入口批次不会再驱动状态机。冻结、结算、充提等
 * 内部 Aeron 链路不拿入口锁，因此可以继续排空；账户输入由 accountBatchLock 在
 * capture 阶段串行化。
 *
 * <p><b>为什么不能只看入口锁</b>：committer 是异步 FIFO 队列，入口批次释放模块锁时
 * 输出包可能还在队列里。快照必须调用 {@link ModuleCommitPipeline#flush(long)} 等到
 * 已入队的包全部提交，否则会把「内存已改、Kafka 未提交」的状态写进快照。
 *
 * <p><b>排空判据</b>：冻结 / 清算 / 冻结回执全部走 Aeron，快照等到三组链路水位
 * 全部追平（发送 ≤ 对端接收）才取切点。委托侧快照<b>只冻结 insert 锁</b>挡住新委托，
 * update 路径（freeze-ack / 撤单）不冻结：改为监控同一链路两端序号相等
 * （{@code order.sendFreezeSeq == account.recvFreezeSeq}、
 * {@code account.sendFreezeAckSeq == order.recvFreezeAckSeq}）且下游队列
 * （8 个 ack ring、order-committer、freeze-sender、settle-sender）为空，此时 update 也已静止。
 * 最后在账户锁 + insert 锁内再 flush + 复检一次，得到真正静止的切点。
 *
 * <p><b>WAL 追平</b>：取切点前还要确认序列号 WAL 已持久化的最大 opSeq 覆盖
 * 委托 / 账户的当前 seq（{@code maxOpSeq >= orderSeq / accountSeq}），避免快照水位
 * 领先 WAL 导致恢复后缺口无法补投（见 {@link #seqWalDrained()}）。
 *
 * <p><b>复制</b>：在 accountLock、全部 symbol insert 锁（以及引擎对象锁）内复制账户、
 * 委托、订单簿和 seq 水位。复制结果全部是不可变副本，释放锁后再做校验、序列化和落盘，
 * 避免长时间阻塞消费。
 *
 * <p><b>恢复不在本阶段实现</b>：快照文件已经记录委托两条 Kafka 状态机输入 topic 的
 * next offset、order-offset-seq 在切点的端位点、accountSeq / orderSeq 与全部链路序号
 * 水位、tradeSettlementIdGenerator 和各订单簿 nextTradeId，供后续加载 / 重放使用。
 * 账户不再记录 Kafka offset，恢复依赖 accountLinkSeqs 与序列号模块。
 *
 * <p><b>单实例前提</b>：入口锁、模块锁、账户 / 委托 / 订单簿状态都是 JVM 内的；只有
 * 单个实例拥有全部输入分区时，快照才是全局一致的状态。多实例部署需要另行设计分区
 * 级快照或共享状态。
 */
@Service
@ConditionalOnProperty(name = "app.kafka.enabled", havingValue = "true", matchIfMissing = true)
public class SnapshotService {

    private static final Logger log = LoggerFactory.getLogger(SnapshotService.class);
    private static final long RETRY_DELAY_MS = 200L;

    private final KafkaClientProperties kafkaProperties;
    private final AdminClient adminClient;
    private final ModuleCommitPipeline orderCommitPipeline;
    private final ModuleCommitPipeline accountCommitPipeline;
    private final OrderEntryLocks orderEntryLocks;
    private final AccountBatchLock accountBatchLock;
    private final AccountApplyPipeline accountApplyPipeline;
    private final OrderSymbolLocks orderSymbolLocks;
    /** 下游队列深度：快照用 ack ring / order-committer / freeze-sender / settle-sender 判定 update 静止。 */
    private final QueueBacklogStats queueBacklog;
    private final AccountService accountService;
    private final OrderService orderService;
    private final MatchingEngine matchingEngine;
    private final AccountOperationService accountOperationService;
    private final OrderOperationService orderOperationService;
    private final OrderSeqWatermarks orderSeqWatermarks;
    private final AccountSeqWatermarks accountSeqWatermarks;
    /** 序列号模块 WAL 水位：快照记录的 seq 不能领先 WAL。 */
    private final SeqWatermarkClient seqWatermarkClient;
    private final FatalState fatalState;
    private final SnapshotProperties properties;
    private final SnapshotWriter writer;
    private final SnapshotBackupStore backupStore;
    private final RecoveryState recoveryState;

    /** 同一进程内只允许一个快照；不同快照共享静态状态，并发执行没有意义。 */
    private final ReentrantLock snapshotLock = new ReentrantLock(true);

    /** 状态机全部 Kafka 输入 topic；快照为每个分区记录恢复起点。 */
    private final List<Target> inputTargets;

    /**
     * offset-seq topic；快照记录它们在切点的逐分区端位点，恢复时从这里开始读映射，
     * 不必从 earliest 全量扫描。
     */
    private final List<String> replayCheckpointTopics;

    /** topic → 分区号列表；topic 分区数在运行期不变，首次查询后缓存。 */
    private final Map<String, List<Integer>> partitionCache = new ConcurrentHashMap<>();

    public SnapshotService(
            KafkaClientProperties kafkaProperties,
            AdminClient adminClient,
            @Qualifier("orderCommitPipeline") ModuleCommitPipeline orderCommitPipeline,
            @Qualifier("accountCommitPipeline") ModuleCommitPipeline accountCommitPipeline,
            OrderEntryLocks orderEntryLocks,
            AccountBatchLock accountBatchLock,
            AccountApplyPipeline accountApplyPipeline,
            OrderSymbolLocks orderSymbolLocks,
            QueueBacklogStats queueBacklog,
            AccountService accountService,
            OrderService orderService,
            MatchingEngine matchingEngine,
            AccountOperationService accountOperationService,
            OrderOperationService orderOperationService,
            OrderSeqWatermarks orderSeqWatermarks,
            AccountSeqWatermarks accountSeqWatermarks,
            SeqWatermarkClient seqWatermarkClient,
            FatalState fatalState,
            SnapshotProperties properties,
            SnapshotWriter writer,
            SnapshotBackupStore backupStore,
            RecoveryState recoveryState) {
        this.kafkaProperties = kafkaProperties;
        this.adminClient = adminClient;
        this.orderCommitPipeline = orderCommitPipeline;
        this.accountCommitPipeline = accountCommitPipeline;
        this.orderEntryLocks = orderEntryLocks;
        this.accountBatchLock = accountBatchLock;
        this.accountApplyPipeline = accountApplyPipeline;
        this.orderSymbolLocks = orderSymbolLocks;
        this.queueBacklog = queueBacklog;
        this.accountService = accountService;
        this.orderService = orderService;
        this.matchingEngine = matchingEngine;
        this.accountOperationService = accountOperationService;
        this.orderOperationService = orderOperationService;
        this.orderSeqWatermarks = orderSeqWatermarks;
        this.accountSeqWatermarks = accountSeqWatermarks;
        this.seqWatermarkClient = seqWatermarkClient;
        this.fatalState = fatalState;
        this.properties = properties;
        this.writer = writer;
        this.backupStore = backupStore;
        this.recoveryState = recoveryState;

        // 冻结 / 清算 / 冻结回执全部走 Aeron，Kafka 只剩下单、撤单两条委托入口。
        this.inputTargets = List.of(
                target("order-commands", "order"),
                target("order-cancels", "order-cancel"));
        this.replayCheckpointTopics = List.of(topic("order-offset-seq"));
    }

    /**
     * 执行一次快照。同步阻塞到文件写完；调用方通常是 admin HTTP 端点。
     *
     * @throws SnapshotInProgressException 已有快照在执行
     * @throws SnapshotUnavailableException fatal / committer 停止 / 超时 / 一致性校验失败
     */
    public SnapshotResult createSnapshot() {
        if (!snapshotLock.tryLock()) {
            throw new SnapshotInProgressException("snapshot is already running");
        }
        try {
            if (!recoveryState.isReady()) {
                throw new SnapshotUnavailableException(
                        "engine is recovering from a snapshot; refusing to take a new snapshot");
            }
            if (fatalState.isFatal()) {
                throw new SnapshotUnavailableException(
                        "engine is fatal; refusing to take a snapshot");
            }
            if (!orderCommitPipeline.isRunning() || !accountCommitPipeline.isRunning()) {
                throw new SnapshotUnavailableException(
                        "transaction committer is not running; refusing to take a snapshot");
            }

            long startNanos = System.nanoTime();
            // 快照必须冻结全部下单分区：按 0..N-1 依次取分区入口锁，再取撤单入口锁；
            // 顺序与下单 consumer 的分区升序一致。账户输入全部走 Aeron，由
            // accountBatchLock 在 capture 阶段串行化，不再有 Kafka 入口锁。
            List<ReentrantLock> entryLocks = new ArrayList<>(orderEntryLocks.placementLocks());
            entryLocks.add(orderEntryLocks.cancelLock());
            acquireEntryLocks(entryLocks);

            SnapshotPayload payload;
            try {
                payload = awaitQuiescenceAndCapture();
            } finally {
                releaseLocks(entryLocks);
            }
            long captureNanos = System.nanoTime();

            if (properties.validateInvariant()) {
                validateInvariant(payload);
            }

            Instant createdAt = Instant.parse(payload.createdAt());
            SnapshotWriter.SnapshotWriteResult written = writer.write(payload, createdAt);
            long durationMillis = TimeUnit.NANOSECONDS.toMillis(
                    System.nanoTime() - startNanos);
            long captureMillis = TimeUnit.NANOSECONDS.toMillis(captureNanos - startNanos);
            long backupId = recordBackup(payload, written, durationMillis);


            return new SnapshotResult(
                    backupId,
                    written.path().toString(),
                    written.sizeBytes(),
                    payload.createdAt(),
                    payload.accountSeq(),
                    payload.orderSeq(),
                    payload.accounts().size(),
                    payload.orderState().orders().size(),
                    payload.books().size(),
                    payload.inputOffsets().size(),
                    durationMillis,
                    written.checksum());
        } finally {
            snapshotLock.unlock();
        }
    }

    /**
     * 把本次快照的恢复水位、文件路径和统计信息写入 MySQL。
     *
     * <p>文件已经原子落盘；数据库写入失败时不会删除文件，而是抛出带路径的错误，
     * 让管理端知道“文件存在但未登记”。主表 + offset 表在同一个事务里写入。
     */
    private long recordBackup(SnapshotPayload payload,
                              SnapshotWriter.SnapshotWriteResult written,
                              long durationMillis) {
        SnapshotBackup backup = new SnapshotBackup();
        backup.setFormatVersion(SnapshotFile.CURRENT_FORMAT_VERSION);
        backup.setInstanceId(payload.instanceId());
        backup.setFilePath(written.path().toString());
        backup.setFileSizeBytes(written.sizeBytes());
        backup.setChecksum(written.checksum());
        backup.setSnapshotCreatedAt(LocalDateTime.ofInstant(
                Instant.parse(payload.createdAt()), ZoneOffset.UTC));
        backup.setAccountSeq(payload.accountSeq());
        backup.setOrderSeq(payload.orderSeq());
        backup.setAccountCount(payload.accounts().size());
        backup.setOrderCount(payload.orderState().orders().size());
        backup.setBookCount(payload.books().size());
        backup.setOffsetCount(payload.inputOffsets().size());
        backup.setDurationMs(durationMillis);

        List<SnapshotBackupOffset> offsets = new ArrayList<>(payload.inputOffsets().size());
        for (TopicPartitionOffset offset : payload.inputOffsets()) {
            SnapshotBackupOffset entity = new SnapshotBackupOffset();
            entity.setTopic(offset.topic());
            entity.setConsumerGroup(offset.group());
            entity.setPartitionNo(offset.partition());
            entity.setNextOffset(offset.nextOffset());
            offsets.add(entity);
        }

        try {
            return backupStore.save(backup, offsets);
        } catch (RuntimeException e) {
            log.error("snapshot file written but failed to record backup metadata: "
                    + "path={}, checksum={}", written.path(), written.checksum(), e);
            throw new SnapshotUnavailableException(
                    "snapshot file written to " + written.path()
                            + " but failed to record backup metadata: " + e.getMessage(), e);
        }
    }

    /** 最近快照列表，按 id 倒序；limit 由调用方/存储层夹取。 */
    public List<SnapshotBackupRecord> listBackups(int limit) {
        return backupStore.list(limit);
    }

    /** 快照详情（含逐分区恢复 offset）；不存在时返回 {@code null}。 */
    public SnapshotBackupDetail getBackup(long id) {
        return backupStore.find(id);
    }

    // ------------------------------------------------------------------
    // 排空
    // ------------------------------------------------------------------

    private SnapshotPayload awaitQuiescenceAndCapture() {
        long deadline = System.nanoTime()
                + TimeUnit.MILLISECONDS.toNanos(properties.drainTimeoutMs());
        int attempt = 0;
        while (true) {
            attempt++;
            if (fatalState.isFatal()) {
                throw new SnapshotUnavailableException(
                        "engine became fatal while draining for snapshot");
            }

            flushPipelines(deadline);
            if (linksDrained() && orderUpdateDrained() && seqWalDrained()) {
                ReentrantLock accountLock = accountBatchLock.reentrantLock();
                // 只冻结 insert 维度：新委托被挡住；update 由 orderUpdateDrained() 监控。
                List<ReentrantLock> orderLocks = orderSymbolLocks.insertLocks();
                boolean accountAcquired = false;
                List<ReentrantLock> orderAcquired = new ArrayList<>(orderLocks.size());
                try {
                    long moduleTimeout = Math.min(properties.moduleLockTimeoutMs(),
                            remainingMillis(deadline));
                    accountAcquired = tryLock(accountLock, moduleTimeout, "account module");
                    if (accountAcquired) {
                        // 并行 apply：accountLock 只挡住新的分发/充值；已分发的批次还要等
                        // 8 个 slot handler 完成（含聚合/发出）。必须在取 order symbol 锁
                        // 之前等待：否则 ack 链无法消费会造成 2003 背压，in-flight 永远不空。
                        boolean pipelineDrained = accountApplyPipeline == null
                                || !accountApplyPipeline.enabled()
                                || accountApplyPipeline.awaitInFlightEmpty(
                                        remainingMillis(deadline));
                        // 按 symbol 升序冻结全部 insert 锁；update 路径不冻结，靠
                        // orderUpdateDrained() 的下游队列 + 链路序号判据保证静止。
                        boolean allOrderLocks = pipelineDrained;
                        for (ReentrantLock orderLock : orderLocks) {
                            if (!allOrderLocks) {
                                break;
                            }
                            moduleTimeout = Math.min(properties.moduleLockTimeoutMs(),
                                    remainingMillis(deadline));
                            if (!tryLock(orderLock, moduleTimeout, "order symbol")) {
                                allOrderLocks = false;
                                break;
                            }
                            orderAcquired.add(orderLock);
                        }
                        if (allOrderLocks) {
                            // 两个模块都停下来后再 flush 一次，并确认序列号 WAL 已追平。
                            flushPipelines(deadline);
                            if (linksDrained() && orderUpdateDrained() && seqWalDrained()) {
                                return capture(deadline);
                            }
                        }
                    }
                } finally {
                    releaseLocks(orderAcquired);
                    if (accountAcquired) {
                        accountLock.unlock();
                    }
                }
            }

            long remainingNanos = deadline - System.nanoTime();
            if (remainingNanos <= 0) {
                throw new SnapshotUnavailableException("snapshot drain timed out after "
                        + properties.drainTimeoutMs() + "ms");
            }
            if (attempt % 25 == 0) {
            }
            sleep(Math.min(RETRY_DELAY_MS,
                    Math.max(1L, TimeUnit.NANOSECONDS.toMillis(remainingNanos))));
        }
    }

    private void flushPipelines(long deadline) {
        try {
            orderCommitPipeline.flush(remainingMillis(deadline));
            accountCommitPipeline.flush(remainingMillis(deadline));
        } catch (IllegalStateException e) {
            // committer fatal / 停止 / flush 超时：快照不可用，不能把未提交状态写进文件。
            throw new SnapshotUnavailableException(
                    "transaction committer flush failed: " + e.getMessage(), e);
        }
    }

    /**
     * Aeron 链路静止判据：每条链路的发送水位必须已被对端接收水位覆盖。
     *
     * <p>冻结：order.sendFreezeSeq ≤ account.recvFreezeSeq；
     * 回执：account.sendFreezeAckSeq ≤ order.recvFreezeAckSeq；
     * 清算：order.sendSettleSeq ≤ account.recvSettleSeq。
     * 任一不满足说明还有账单在 Aeron 在途或未被对端应用，快照继续等待。
     */
    private boolean linksDrained() {
        return orderSeqWatermarks.sendFreezeSeq() <= accountSeqWatermarks.recvFreezeSeq()
                && accountSeqWatermarks.sendFreezeAckSeq()
                        <= orderSeqWatermarks.recvFreezeAckSeq()
                && orderSeqWatermarks.sendSettleSeq() <= accountSeqWatermarks.recvSettleSeq();
    }

    /**
     * 序列号 WAL 追平判据：快照记录的当前 seq 必须已经写进序列号模块的 WAL。
     *
     * <p>快照恢复以序列号 WAL 为唯一重放源；快照水位不能领先 WAL，否则重启后从快照
     * 水位继续，对应记录却不在 WAL 里，缺口无法补投。
     *
     * <p>两个模块的 opSeq 都是连续写入 WAL 的：委托每个 Kafka 输入 record 都写一条
     * 记录（有账单写 FREEZE/SETTLE，全部被拒绝写无输出的 INPUT_APPLIED），账户每个
     * 输入批次都写一条 APPLY_ORDER journal。因此直接比较 WAL 已持久化的最大 opSeq
     * 与内存当前 seq 即可。
     */
    private boolean seqWalDrained() {
        try {
            return seqWatermarkClient.maxOpSeq(ModuleId.ORDER)
                            >= orderOperationService.currentSeq()
                    && seqWatermarkClient.maxOpSeq(ModuleId.ACCOUNT)
                            >= accountOperationService.currentSeq();
        } catch (RuntimeException e) {
            throw new SnapshotUnavailableException(
                    "failed to query seq WAL watermark: " + e.getMessage(), e);
        }
    }

    /**
     * 委托侧 update 路径静止判据（快照不冻结 update 锁，改为监控）：
     * <ol>
     *   <li><b>两个 linkSeq 相等</b>：同一链路的两端计数相等——
     *       {@code order.sendFreezeSeq == account.recvFreezeSeq}（冻结命令全部送达账户）且
     *       {@code account.sendFreezeAckSeq == order.recvFreezeAckSeq}（回执全部收到并应用）。
     *       注意 sendFreezeSeq 与 recvFreezeAckSeq 是不同序列，不能互相比较；</li>
     *   <li><b>下游队列为空</b>：8 个 {@code order-ack-ring-*}、{@code order-committer}
     *       与 {@code freeze-sender} / {@code settle-sender} 深度都为 0，没有已派发未处理或待发送的输出。</li>
     * </ol>
     *
     * <p>此时下单已被入口锁 + insert 锁挡住、撤单被撤单入口锁挡住，freeze-ack 也已
     * 全部应用，委托状态（orders / 订单簿 / tradeSettlementIdGenerator）不再变化。
     *
     * <p>队列监控依赖 {@code app.metrics.queues.enabled}；关闭指标时只保留
     * linkSeq 判据。
     */
    private boolean orderUpdateDrained() {
        if (orderSeqWatermarks.sendFreezeSeq() != accountSeqWatermarks.recvFreezeSeq()
                || accountSeqWatermarks.sendFreezeAckSeq()
                        != orderSeqWatermarks.recvFreezeAckSeq()) {
            return false;
        }
        for (QueueBacklogStats.QueueBacklogView queue : queueBacklog.view()) {
            if (queue.depth() > 0L && isOrderUpdateQueue(queue.name())) {
                return false;
            }
        }
        return true;
    }

    private static boolean isOrderUpdateQueue(String name) {
        return name.startsWith(QueueBacklogStats.RING_ORDER_ACK_PREFIX)
                || QueueBacklogStats.FIFO_ORDER_COMMIT.equals(name)
                // 冻结 / 清算 sender 里也可能有待发的“无输出输入”WAL 记录。
                || QueueBacklogStats.FIFO_FREEZE_SENDER.equals(name)
                || QueueBacklogStats.FIFO_SETTLE_SENDER.equals(name);
    }

    // ------------------------------------------------------------------
    // 静止点复制
    // ------------------------------------------------------------------

    private SnapshotPayload capture(long deadline) {
        List<AccountView> accounts = accountService.snapshotAccounts();
        OrderStateSnapshot orderState = orderService.snapshotState();
        List<OrderBookSnapshot> books = matchingEngine.snapshot();
        long accountSeq = accountOperationService.currentSeq();
        long orderSeq = orderOperationService.currentSeq();
        OrderLinkSeqSnapshot orderLinkSeqs = new OrderLinkSeqSnapshot(
                orderSeqWatermarks.sendFreezeSeq(),
                orderSeqWatermarks.recvFreezeAckSeq(),
                orderSeqWatermarks.sendSettleSeq(),
                orderSeqWatermarks.recvSettleAckSeq());
        AccountLinkSeqSnapshot accountLinkSeqs = new AccountLinkSeqSnapshot(
                accountSeqWatermarks.flowId(),
                accountSeqWatermarks.recvDepositSeq(),
                accountSeqWatermarks.sendDepositResultSeq(),
                accountSeqWatermarks.recvFreezeSeq(),
                accountSeqWatermarks.sendFreezeAckSeq(),
                accountSeqWatermarks.recvSettleSeq(),
                accountSeqWatermarks.sendSettleAckSeq());
        List<TopicPartitionOffset> inputOffsets = readInputOffsets(deadline);
        List<ReplayCheckpoint> replayCheckpoints = readReplayCheckpoints(deadline);
        return new SnapshotPayload(
                kafkaProperties.instanceId(),
                Instant.now().toString(),
                accountSeq,
                orderSeq,
                orderState,
                accounts,
                books,
                orderLinkSeqs,
                accountLinkSeqs,
                inputOffsets,
                replayCheckpoints);
    }

    private List<TopicPartitionOffset> readInputOffsets(long deadline) {
        List<TopicPartitionOffset> offsets = new ArrayList<>();
        for (Target target : inputTargets) {
            Map<TopicPartition, OffsetAndMetadata> committed =
                    committedOffsets(target.group(), deadline);
            for (int partition : partitionsOf(target.topic(), deadline)) {
                TopicPartition topicPartition = new TopicPartition(target.topic(), partition);
                offsets.add(new TopicPartitionOffset(
                        target.topic(), target.group(), partition,
                        committedOffset(committed, topicPartition)));
            }
        }
        offsets.sort(Comparator.comparing(TopicPartitionOffset::topic)
                .thenComparing(TopicPartitionOffset::group)
                .thenComparingInt(TopicPartitionOffset::partition));
        return List.copyOf(offsets);
    }

    /**
     * 读取 order-offset-seq 在快照切点的 end offset。
     *
     * <p>调用方已经 flush 两个 committer 并持有账户 / 委托模块锁，不会再有新的
     * offset-seq 记录提交；使用 {@code read_committed} 的 latest 位点，排除尚未提交的
     * 事务记录。恢复时从这里开始读映射，再用快照 seq 水位过滤。
     */
    private List<ReplayCheckpoint> readReplayCheckpoints(long deadline) {
        Map<TopicPartition, Long> ends = endOffsets(replayCheckpointTopics, deadline);
        List<ReplayCheckpoint> checkpoints = new ArrayList<>();
        for (String topic : replayCheckpointTopics) {
            for (int partition : partitionsOf(topic, deadline)) {
                TopicPartition topicPartition = new TopicPartition(topic, partition);
                checkpoints.add(new ReplayCheckpoint(
                        topic, partition, ends.getOrDefault(topicPartition, 0L)));
            }
        }
        checkpoints.sort(Comparator.comparing(ReplayCheckpoint::topic)
                .thenComparingInt(ReplayCheckpoint::partition));
        return List.copyOf(checkpoints);
    }

    /**
     * 校验「每 (userId, currency) 的未成交委托剩余冻结 == 账户冻结」。
     *
     * <p>只有真正静止的切点才能满足：ACCEPTED 委托（等待冻结回执）说明内部 topic
     * 还没排空；剩余冻结为负或两边不等，说明内存状态或 offset 切点有问题。校验失败
     * 时不写文件。快照加载端复用同一份校验。
     */
    private void validateInvariant(SnapshotPayload payload) {
        try {
            SnapshotInvariantValidator.validate(payload.accounts(), payload.orderState());
        } catch (IllegalStateException e) {
            throw new SnapshotUnavailableException(e.getMessage());
        }
    }

    // ------------------------------------------------------------------
    // Kafka 元数据
    // ------------------------------------------------------------------

    private Map<TopicPartition, Long> endOffsets(List<String> topics, long deadline) {
        Map<TopicPartition, OffsetSpec> request = new HashMap<>();
        for (String topic : topics) {
            for (int partition : partitionsOf(topic, deadline)) {
                request.put(new TopicPartition(topic, partition), OffsetSpec.latest());
            }
        }
        Map<TopicPartition, ListOffsetsResult.ListOffsetsResultInfo> infos = call(
                adminClient.listOffsets(request,
                                new ListOffsetsOptions(IsolationLevel.READ_COMMITTED))
                        .all(),
                deadline, "end offsets");
        Map<TopicPartition, Long> result = new HashMap<>(infos.size());
        infos.forEach((topicPartition, info) ->
                result.put(topicPartition, info.offset()));
        return result;
    }

    private Map<TopicPartition, OffsetAndMetadata> committedOffsets(String group, long deadline) {
        try {
            return adminClient.listConsumerGroupOffsets(group)
                    .partitionsToOffsetAndMetadata()
                    .get(remainingMillis(deadline), TimeUnit.MILLISECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new SnapshotUnavailableException(
                    "interrupted while reading committed offsets for group " + group);
        } catch (ExecutionException e) {
            if (e.getCause() instanceof GroupIdNotFoundException) {
                // 组还没有提交过 offset：所有分区都按 offset 0 处理。
                return Map.of();
            }
            throw new SnapshotUnavailableException(
                    "failed to read committed offsets for group " + group
                            + ": " + e.getCause(), e);
        } catch (TimeoutException e) {
            throw new SnapshotUnavailableException(
                    "timed out reading committed offsets for group " + group);
        }
    }

    private List<Integer> partitionsOf(String topic, long deadline) {
        List<Integer> cached = partitionCache.get(topic);
        if (cached != null) {
            return cached;
        }
        synchronized (partitionCache) {
            cached = partitionCache.get(topic);
            if (cached != null) {
                return cached;
            }
            Map<String, TopicDescription> descriptions = call(
                    adminClient.describeTopics(List.of(topic)).allTopicNames(),
                    deadline, "topic description for " + topic);
            TopicDescription description = descriptions.get(topic);
            if (description == null) {
                throw new SnapshotUnavailableException("topic not found: " + topic);
            }
            List<Integer> partitions = description.partitions().stream()
                    .map(partition -> partition.partition())
                    .sorted()
                    .toList();
            partitionCache.put(topic, partitions);
            return partitions;
        }
    }

    private static long committedOffset(Map<TopicPartition, OffsetAndMetadata> committed,
                                        TopicPartition topicPartition) {
        OffsetAndMetadata offset = committed.get(topicPartition);
        return offset == null ? 0L : offset.offset();
    }

    private static <T> T call(KafkaFuture<T> future, long deadline, String action) {
        try {
            return future.get(remainingMillis(deadline), TimeUnit.MILLISECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new SnapshotUnavailableException("interrupted while reading " + action);
        } catch (ExecutionException e) {
            throw new SnapshotUnavailableException(
                    "failed to read " + action + ": " + e.getCause(), e);
        } catch (TimeoutException e) {
            throw new SnapshotUnavailableException("timed out reading " + action);
        }
    }

    // ------------------------------------------------------------------
    // 锁与辅助
    // ------------------------------------------------------------------

    private void acquireEntryLocks(List<ReentrantLock> locks) {
        long deadline = System.nanoTime()
                + TimeUnit.MILLISECONDS.toNanos(properties.entryLockTimeoutMs());
        List<ReentrantLock> acquired = new ArrayList<>(locks.size());
        try {
            for (ReentrantLock lock : locks) {
                if (!tryLock(lock, remainingMillis(deadline), "entry")) {
                    throw new SnapshotUnavailableException(
                            "timed out acquiring snapshot entry locks after "
                                    + properties.entryLockTimeoutMs() + "ms");
                }
                acquired.add(lock);
            }
        } finally {
            if (acquired.size() != locks.size()) {
                releaseLocks(acquired);
            }
        }
    }

    private static boolean tryLock(ReentrantLock lock, long timeoutMillis, String name) {
        try {
            return lock.tryLock(Math.max(1L, timeoutMillis), TimeUnit.MILLISECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new SnapshotUnavailableException(
                    "interrupted while acquiring " + name + " lock");
        }
    }

    private static void releaseLocks(List<ReentrantLock> locks) {
        for (int index = locks.size() - 1; index >= 0; index--) {
            locks.get(index).unlock();
        }
    }

    private static long remainingMillis(long deadlineNanos) {
        long remainingNanos = deadlineNanos - System.nanoTime();
        if (remainingNanos <= 0) {
            throw new SnapshotUnavailableException("snapshot operation timed out");
        }
        return Math.max(1L, TimeUnit.NANOSECONDS.toMillis(remainingNanos));
    }

    private static void sleep(long millis) {
        try {
            Thread.sleep(millis);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new SnapshotUnavailableException(
                    "interrupted while waiting for snapshot quiescence");
        }
    }

    private Target target(String topicKey, String groupKey) {
        String topic = topic(topicKey);
        String group = kafkaProperties.groups().get(groupKey);
        if (group == null || group.isBlank()) {
            throw new IllegalStateException("missing app.kafka.groups." + groupKey);
        }
        return new Target(topic, group);
    }

    private String topic(String topicKey) {
        String topic = kafkaProperties.topics().get(topicKey);
        if (topic == null || topic.isBlank()) {
            throw new IllegalStateException("missing app.kafka.topics." + topicKey);
        }
        return topic;
    }

    private record Target(String topic, String group) {
    }
}
