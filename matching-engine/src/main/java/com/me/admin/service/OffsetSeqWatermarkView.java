package com.me.admin.service;

/**
 * {@code tb_offset_seq} 中一个模块的最新消费水位。
 *
 * <p>{@link #opSeq()} 是最后一条已消费 offset-seq 映射的 orderSeq / accountSeq：
 * 快照选择用它作上限（账户快照的 {@code account_seq} 不能超过 account 行的
 * {@code op_seq}，委托快照的 {@code order_seq} 不能超过 order 行的 {@code op_seq}）；
 * {@link #partitionOffsetsJson()} 是 order 行的输入 topic/partition 累计 offset。
 *
 * <p>链路序号水位不在本行：快照 payload 的 {@code OrderLinkSeqSnapshot} /
 * {@code AccountLinkSeqSnapshot} 在快照切点记录，并在恢复时还原。
 */
public record OffsetSeqWatermarkView(
        String module,
        /** offset-seq topic。 */
        String topic,
        /** 最后一条 offset-seq 记录的 Kafka 分区。 */
        int partitionNo,
        /** 最后一条 offset-seq 记录的 Kafka offset（JSON 覆盖游标）。 */
        long kafkaOffset,
        /** 记录内最后一条映射的 orderSeq / accountSeq。 */
        long opSeq,
        /** order 行：按输入 topic/partition 的已应用最大 offset（JSON）；account 行 null。 */
        String partitionOffsetsJson) {
}
