package com.me.admin.service;

/**
 * {@code tb_offset_seq} 中一个模块的最新消费水位。
 *
 * <p>快照选择用 {@link #opSeq()} 作为上限（归档时模块当前的操作序列号水位）：账户快照的
 * {@code account_seq} 不能超过 account 行的 {@code op_seq}，委托快照的 {@code order_seq}
 * 不能超过 order 行的 {@code op_seq}。其余字段是该模块归档时的完整序列号水位，仅用于
 * 诊断 / 对账：
 * <ul>
 *   <li>account 行：{@code flowId} + 六条链路序号；</li>
 *   <li>order 行：四条链路序号；</li>
 *   <li>不适用于当前模块的字段为 0。</li>
 * </ul>
 */
public record OffsetSeqWatermarkView(
        String module,
        /** offset-seq topic。 */
        String topic,
        /** 最后一条 offset-seq 记录的 Kafka 分区。 */
        int partitionNo,
        /** 最后一条 offset-seq 记录的 Kafka offset（JSON 覆盖游标）。 */
        long kafkaOffset,
        /** 记录内的映射条数。 */
        int entryCount,
        long opSeq,
        long flowId,
        long recvDepositSeq,
        long sendDepositResultSeq,
        long recvFreezeSeq,
        long sendFreezeAckSeq,
        long recvSettleSeq,
        long sendSettleAckSeq,
        long sendFreezeSeq,
        long recvFreezeAckSeq,
        long sendSettleSeq,
        long recvSettleAckSeq,
        /** order 行：按输入 topic/partition 的已应用最大 offset（JSON）；account 行 null。 */
        String partitionOffsetsJson) {
}
