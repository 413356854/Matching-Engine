package com.me.account.service;

import com.me.account.dto.AccountOperationResult;
import com.me.account.dto.AeronDepositCommandsBatch;
import com.me.account.dto.AeronFreezeCommandsBatch;
import com.me.account.dto.AeronSettlementBatch;
import com.me.kafka.BatchOutput;
import com.me.seq.protocol.WalRecord;
import java.util.List;

/**
 * 账户操作执行器：Aeron 账单（冻结 / 清算 / admin 充提）的统一业务入口。
 *
 * <p>每个 {@code execute*} 方法在账户全局锁内完成一个消费批次：
 * <ol>
 *   <li>批次之间严格串行；批内命令按输入顺序执行，同一账户由账户分片锁保证互斥；</li>
 *   <li>每批分配一个 accountSeq，并在 APPLY_ORDER journal 中记录
 *       {@code (accountSeq, 输入链路, linkSeq)}，快照恢复后按这个顺序重放；</li>
 *   <li>在同一把 accountLock 内把资金流水和 offset-seq 映射（accountSeq + linkSeq，
 *       Kafka 位置留白）写入调用方传入的 {@link BatchOutput}，由模块 committer 按 FIFO
 *       发送；冻结回执走 Aeron，不经过 BatchOutput；</li>
 *   <li>返回 {@link AccountOperationResult}（输出内容的快照，供调用方检查 / 测试）：
 *       输入映射、资金流水与（冻结链路的）回执。</li>
 * </ol>
 *
 * <p>恢复权威是序列号模块 WAL 与快照。
 *
 * <p>本服务不缓存拒绝结果：整批回滚后的重投会按当时的余额重新执行。结算被拒绝时
 * 直接抛错进入 fatal，等待重启与恢复。
 */
public interface AccountOperationService {

    /**
     * 执行一条 Aeron 冻结账单（委托模块已分配 {@code linkSeq}）。
     *
     * <p>没有 Kafka 输入 offset，因此不发布 offset-seq；接收序列号先推进，再按
     * 「操作账户序列号」执行冻结，最后按「发送委托冻结序列号」回传账单回执。
     */
    AccountOperationResult executeFreezeCommands(
            AeronFreezeCommandsBatch batch, BatchOutput output);

    /**
     * 执行一条 Aeron 清算账单（委托模块已分配 {@code linkSeq}）。
     *
     * <p>没有 Kafka 输入 offset，不发布 offset-seq；接收序列号先推进，再按
     * 「操作账户序列号」执行清算。
     */
    AccountOperationResult executeSettlements(AeronSettlementBatch batch, BatchOutput output);

    /**
     * 执行一条 admin 充值 / 提现命令（admin 已分配 {@code linkSeq}）。
     *
     * <p>与冻结 / 清算一致：先推进「接收系统充提序列号」去重，再分配操作账户序列号并
     * 执行；命令同时写入 ADMIN/DEPOSIT WAL，快照恢复后按 WAL 重放。
     */
    AccountOperationResult executeDepositCommands(
            AeronDepositCommandsBatch batch, BatchOutput output);

    /**
     * WAL 回放派生回执：为「已应用、但崩溃前 FREEZE_ACK 记录未落盘」的冻结输入补写
     * 一条回执 WAL 记录。
     *
     * <p>只 append 序列号模块（2007），不直接发 2003：队列同步随后从 WAL 读取该回执
     * 并补发，保证订正后的 WAL 自洽。{@code result} 是回放路径串行执行返回的冻结结果，
     * 与原始在线执行结果一致。
     */
    void persistDerivedFreezeAck(long opSeq, AeronFreezeCommandsBatch batch,
                                 AccountOperationResult result);

    /**
     * 最近一次分配到的全局序号。
     *
     * <p>备份快照可以用它标记「已执行的账户操作水位」；读取时不会阻塞正在执行的批次，
     * 快照实现需要在账户全局锁内调用才能得到一致水位。
     */
    long currentSeq();

    /**
     * 恢复 / 重放用：把全局序号计数器设为指定值。
     *
     * <p>只能在启动恢复阶段、consumer 尚未启动时调用。允许向前跳（失败事务已分配但
     * 未提交的 seq 会形成空洞），不允许回退。
     */
    void restoreSeq(long seq);

    // ------------------------------------------------------------------
    // 队列开关 / 队列同步（供序列号模块调用）
    // ------------------------------------------------------------------

    /**
     * 队列就绪开关：默认 false。
     *
     * <p>false 时账户模块：
     * <ul>
     *   <li>不得从 2002（freeze）/ 2004（settle）订阅取元素；</li>
     *   <li>不得分配 {@code sendFreezeAckSeq}（不产出 2003 冻结回执）。</li>
     * </ul>
     * 回放期间 {@code execute*Commands} 的 replay / discard 分支直接调用本服务恢复内存，
     * 不经过队列开关；只有正常消费 / 产出路径受开关约束。replay 分支只收集 Kafka 输出，
     * 由 committer 在入队时按本开关 + offset_seq 归档水位过滤。
     */
    boolean queueEnabled();

    /** 打开 / 关闭队列就绪开关；由序列号模块在清除 / 同步队列时调用。 */
    void setQueueEnabled(boolean enabled);

    /**
     * 清空 freeze / settle 两条 Aeron 订阅中尚未消费的消息。
     *
     * <p>调用前必须已经通过 {@link #setQueueEnabled(boolean)} 关闭开关；返回丢弃的
     * fragment 数。回放开始前由序列号模块调用，保证回放看到的是快照 + WAL，而不是
     * 崩溃前残留在 Aeron 队列里的半消费消息。
     */
    int clearQueueMessages();

    /**
     * 序列号队列同步：把 WAL 中缺失的 FREEZE_ACK 原始帧按 linkSeq 升序重新发送到
     * 账户 → 委托的 2003 队列。
     *
     * <p>{@code records} 由序列号模块按 WAL 读取并校验 {@code linkSeq} 连续；本方法只做
     * 原始 payload 到 Aeron 帧的还原与 offer，不重新编码、不分配新 linkSeq。调用前队列
     * 开关必须保持关闭，发送完成后由序列号模块统一打开。
     */
    void republishFreezeAckFrames(List<WalRecord> records);
}
