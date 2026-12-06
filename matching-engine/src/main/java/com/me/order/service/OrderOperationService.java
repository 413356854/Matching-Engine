package com.me.order.service;

import com.me.kafka.BatchOutput;
import com.me.order.dto.OrderOperationResult;
import com.me.seq.protocol.WalRecord;
import com.me.shared.event.AeronFreezeResultBatch;
import com.me.shared.order.OrderCancelBatch;
import com.me.shared.order.OrderCommandBatch;
import java.util.List;
import org.apache.kafka.clients.consumer.ConsumerRecord;

/**
 * 委托操作执行器：Kafka 输入（下单命令、撤单命令）与 Aeron 回执（冻结结果）的业务入口。
 *
 * <p>每个 {@code execute*} 方法在全局 {@code orderLock} 内完成一个消费批次：
 * <ol>
 *   <li>批次之间严格串行；批内记录在消费线程上顺序执行（下单逐条保存、冻结回执
 *       顺序更新 + 聚合撮合 + 顺序清算、撤单顺序查询 + 聚合撤销 + 顺序更新）；</li>
 *   <li>处理完成后按输入顺序分配 {@code orderSeq}；Kafka 输入记录每条一个，
 *       Aeron 回执每个账单一个；</li>
 *   <li>撮合对 / 委托历史和 offset-seq 映射写入 {@link BatchOutput}，由模块 committer
 *       按 FIFO 发送；冻结 / 清算账单走 Aeron（序列号模块 WAL + 对端模块），不经过
 *       Kafka；</li>
 *   <li>返回 {@link OrderOperationResult}（输出内容的快照，供调用方检查 / 测试）。</li>
 * </ol>
 *
 * <p>输入 offset 只做诊断水位，不再与输出做 Kafka 事务级原子提交；恢复权威是序列号模块
 * WAL + 快照。
 */
public interface OrderOperationService {

    /** 执行一个 {@code me.order.commands-batch} 下单批次。 */
    OrderOperationResult executeCommands(
            List<ConsumerRecord<String, OrderCommandBatch>> records, BatchOutput output);

    /**
     * 执行一条 Aeron 冻结回执（账户模块已分配 {@code linkSeq}）。
     *
     * <p>没有 Kafka 输入 offset，不发布 offset-seq；撮合 / 清算 / 委托历史仍走 Kafka。
     */
    OrderOperationResult executeFreezeResults(AeronFreezeResultBatch batch, BatchOutput output);

    /**
     * 已由 ack dispatcher 完成 linkSeq 去重与顺序保证：只应用批次，不检查/推进
     * 全局接收水位（水位由 dispatcher 的连续完成序列器推进）。
     */
    OrderOperationResult executeFreezeResultsOrdered(AeronFreezeResultBatch batch,
                                                     BatchOutput output);

    /** 执行一个 {@code me.order.cancels-batch} 撤单批次。 */
    OrderOperationResult executeCancels(
            List<ConsumerRecord<String, OrderCancelBatch>> records, BatchOutput output);

    /**
     * 最近一次分配到的全局序号。
     *
     * <p>备份快照可以用它标记「已执行的委托操作水位」；读取时不会阻塞正在执行的批次，
     * 快照实现需要在委托全局锁内调用才能得到一致水位。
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
     * <p>false 时委托模块：
     * <ul>
     *   <li>不得分配 {@code sendFreezeSeq / sendSettleSeq}（不产出 2002 / 2004 账单）；</li>
     *   <li>不得从 2003（freeze-ack）订阅取元素。</li>
     * </ul>
     * 回放期间 {@code execute*} 的 replay / discard 分支直接调用本服务恢复内存，不经过
     * 队列开关；只有正常消费 / 产出路径受开关约束。replay 分支只收集 Kafka 输出，由
     * committer 在入队时按本开关 + offset_seq 归档水位过滤。
     */
    boolean queueEnabled();

    /** 打开 / 关闭队列就绪开关；由序列号模块在清除 / 同步队列时调用。 */
    void setQueueEnabled(boolean enabled);

    /**
     * 清空 2003（freeze-ack）订阅中尚未消费的消息。
     *
     * <p>调用前必须已经通过 {@link #setQueueEnabled(boolean)} 关闭开关；返回丢弃的
     * fragment 数。
     */
    int clearQueueMessages();

    /**
     * 序列号队列同步：把 WAL 中缺失的 FREEZE 原始帧按 linkSeq 升序重新发送到
     * 委托 → 账户的 2002 队列。
     *
     * <p>{@code records} 由序列号模块按 WAL 读取并校验 {@code linkSeq} 连续；本方法只做
     * 原始 payload 到 Aeron 帧的还原与 offer，不重新编码、不分配新 linkSeq。调用前队列
     * 开关必须保持关闭，发送完成后由序列号模块统一打开。
     */
    void republishFreezeFrames(List<WalRecord> records);

    /**
     * 序列号队列同步：把 WAL 中缺失的 SETTLE 原始帧按 linkSeq 升序重新发送到
     * 委托 → 账户的 2004 队列。约束与 {@link #republishFreezeFrames(List)} 相同。
     */
    void republishSettleFrames(List<WalRecord> records);
}
