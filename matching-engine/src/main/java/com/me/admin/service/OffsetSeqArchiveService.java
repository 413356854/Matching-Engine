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
}
