package com.me.admin.service;

import com.me.admin.entity.OffsetSeqWatermark;

/**
 * offset-seq 消费水位归档：把每个 poll 批次的最后一条记录写入 MySQL {@code tb_offset_seq}。
 */
public interface OffsetSeqArchiveService {

    /**
     * 按 {@code module} 覆盖写入最新水位。
     *
     * <p>调用方负责填充 module / topic / 分区 / offset / opSeq / entryCount，
     * 以及该模块对应的全部 seq 水位；不适用于该模块的水位列保持实体默认值 0。
     */
    void archive(OffsetSeqWatermark watermark);

    /**
     * 读取一个模块的最新水位；表里没有该模块记录时返回 {@code null}。
     *
     * <p>快照恢复用它选择「不晚于已归档 opSeq」的最近快照。
     */
    OffsetSeqWatermarkView latest(String module);

    /**
     * 恢复线程补齐 offset-seq gap 后，回写 order 行的累计输入分区 JSON 与覆盖游标。
     *
     * <p>只更新 {@code topic / partition_no / kafka_offset / partition_offsets_json}；
     * 不动 {@code op_seq} 与链路水位列。row 不存在时更新 0 行。
     */
    void updateOrderInputOffsets(String topic, int partitionNo, long kafkaOffset,
                                 String partitionOffsetsJson);

    /**
     * 全量重建（旧 row 没有 JSON，或 Kafka offset 空间已重置）时覆盖 order 行的
     * 输入分区 JSON 与覆盖游标；{@code kafkaOffset} 允许下调。
     */
    void resetOrderInputOffsets(String topic, int partitionNo, long kafkaOffset,
                                String partitionOffsetsJson);
}
