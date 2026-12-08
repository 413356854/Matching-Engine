package com.me.admin.service.impl;

import com.baomidou.mybatisplus.core.conditions.query.LambdaQueryWrapper;
import com.me.admin.entity.OffsetSeqWatermark;
import com.me.admin.mapper.OffsetSeqWatermarkMapper;
import com.me.admin.service.OffsetSeqArchiveService;
import com.me.admin.service.OffsetSeqWatermarkView;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

/**
 * offset-seq 消费水位实现：每个 poll 批次只写一行，按 module 覆盖更新。
 */
@Service
public class OffsetSeqArchiveServiceImpl implements OffsetSeqArchiveService {

    private static final Logger log = LoggerFactory.getLogger(OffsetSeqArchiveServiceImpl.class);

    private final OffsetSeqWatermarkMapper mapper;

    public OffsetSeqArchiveServiceImpl(OffsetSeqWatermarkMapper mapper) {
        this.mapper = mapper;
    }

    @Override
    public void archive(OffsetSeqWatermark watermark) {
        mapper.upsert(watermark);
    }

    @Override
    public void updateOrderInputOffsets(String topic, int partitionNo, long kafkaOffset,
                                        String partitionOffsetsJson) {
        int updated = mapper.updateOrderInputOffsets("order", topic, partitionNo,
                kafkaOffset, partitionOffsetsJson);
        if (updated == 0) {
            log.debug("order offset-seq row not found; input offsets json not persisted");
        }
    }

    @Override
    public void resetOrderInputOffsets(String topic, int partitionNo, long kafkaOffset,
                                       String partitionOffsetsJson) {
        int updated = mapper.resetOrderInputOffsets("order", topic, partitionNo,
                kafkaOffset, partitionOffsetsJson);
        if (updated == 0) {
            log.debug("order offset-seq row not found; input offsets json not persisted");
        }
    }

    @Override
    public OffsetSeqWatermarkView latest(String module) {
        OffsetSeqWatermark row = mapper.selectOne(
                new LambdaQueryWrapper<OffsetSeqWatermark>()
                        .eq(OffsetSeqWatermark::getModule, module));
        if (row == null) {
            return null;
        }
        return new OffsetSeqWatermarkView(
                row.getModule(),
                row.getTopic(),
                row.getPartitionNo() == null ? 0 : row.getPartitionNo(),
                row.getKafkaOffset() == null ? -1L : row.getKafkaOffset(),
                row.getEntryCount() == null ? 0 : row.getEntryCount(),
                row.getOpSeq(),
                row.getFlowId(),
                row.getRecvDepositSeq(),
                row.getSendDepositResultSeq(),
                row.getRecvFreezeSeq(),
                row.getSendFreezeAckSeq(),
                row.getRecvSettleSeq(),
                row.getSendSettleAckSeq(),
                row.getSendFreezeSeq(),
                row.getRecvFreezeAckSeq(),
                row.getSendSettleSeq(),
                row.getRecvSettleAckSeq(),
                row.getPartitionOffsetsJson());
    }
}
