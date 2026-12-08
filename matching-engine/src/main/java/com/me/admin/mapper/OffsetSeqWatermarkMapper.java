package com.me.admin.mapper;

import com.baomidou.mybatisplus.core.mapper.BaseMapper;
import com.me.admin.entity.OffsetSeqWatermark;
import org.apache.ibatis.annotations.Insert;
import org.apache.ibatis.annotations.Param;
import org.apache.ibatis.annotations.Update;

/**
 * offset-seq 消费水位表 {@code tb_offset_seq} 的 MyBatis-Plus Mapper。
 */
public interface OffsetSeqWatermarkMapper extends BaseMapper<OffsetSeqWatermark> {

    /**
     * 按 {@code module} 覆盖写入最新水位：首次消费插入，后续更新 topic / 分区 / offset /
     * opSeq、两个模块的全部 seq 水位与 entryCount。
     */
    @Insert("""
            INSERT INTO tb_offset_seq
                (module, topic, partition_no, kafka_offset, op_seq,
                 flow_id, recv_deposit_seq, send_deposit_result_seq, recv_freeze_seq,
                 send_freeze_ack_seq, recv_settle_seq, send_settle_ack_seq,
                 send_freeze_seq, recv_freeze_ack_seq, send_settle_seq, recv_settle_ack_seq,
                 entry_count, partition_offsets_json)
            VALUES
                (#{module}, #{topic}, #{partitionNo}, #{kafkaOffset}, #{opSeq},
                 #{flowId}, #{recvDepositSeq},
                 #{sendDepositResultSeq}, #{recvFreezeSeq}, #{sendFreezeAckSeq},
                 #{recvSettleSeq}, #{sendSettleAckSeq}, #{sendFreezeSeq},
                 #{recvFreezeAckSeq}, #{sendSettleSeq}, #{recvSettleAckSeq},
                 #{entryCount}, #{partitionOffsetsJson})
            ON DUPLICATE KEY UPDATE
                topic = VALUES(topic),
                partition_no = VALUES(partition_no),
                kafka_offset = VALUES(kafka_offset),
                op_seq = VALUES(op_seq),
                flow_id = VALUES(flow_id),
                recv_deposit_seq = VALUES(recv_deposit_seq),
                send_deposit_result_seq = VALUES(send_deposit_result_seq),
                recv_freeze_seq = VALUES(recv_freeze_seq),
                send_freeze_ack_seq = VALUES(send_freeze_ack_seq),
                recv_settle_seq = VALUES(recv_settle_seq),
                send_settle_ack_seq = VALUES(send_settle_ack_seq),
                send_freeze_seq = VALUES(send_freeze_seq),
                recv_freeze_ack_seq = VALUES(recv_freeze_ack_seq),
                send_settle_seq = VALUES(send_settle_seq),
                recv_settle_ack_seq = VALUES(recv_settle_ack_seq),
                entry_count = VALUES(entry_count),
                partition_offsets_json = COALESCE(
                        VALUES(partition_offsets_json), partition_offsets_json),
                updated_at = CURRENT_TIMESTAMP(3)
            """)
    int upsert(OffsetSeqWatermark watermark);

    /**
     * 只更新 order 行的输入分区累计 JSON 与覆盖游标；不动 op_seq / 链路水位列。
     *
     * <p>恢复线程补齐 offset-seq gap 后写回，供下一次启动直接使用完整 JSON。
     * {@code kafka_offset} 只增不减。
     */
    @Update("""
            UPDATE tb_offset_seq
               SET topic = #{topic},
                   partition_no = #{partitionNo},
                   kafka_offset = GREATEST(kafka_offset, #{kafkaOffset}),
                   partition_offsets_json = #{partitionOffsetsJson},
                   updated_at = CURRENT_TIMESTAMP(3)
             WHERE module = #{module}
            """)
    int updateOrderInputOffsets(@Param("module") String module,
                                @Param("topic") String topic,
                                @Param("partitionNo") int partitionNo,
                                @Param("kafkaOffset") long kafkaOffset,
                                @Param("partitionOffsetsJson") String partitionOffsetsJson);

    /**
     * 全量重建时覆盖 order 行：{@code kafka_offset} 允许下调（旧值可能来自另一轮
     * Kafka offset 空间）。
     */
    @Update("""
            UPDATE tb_offset_seq
               SET topic = #{topic},
                   partition_no = #{partitionNo},
                   kafka_offset = #{kafkaOffset},
                   partition_offsets_json = #{partitionOffsetsJson},
                   updated_at = CURRENT_TIMESTAMP(3)
             WHERE module = #{module}
            """)
    int resetOrderInputOffsets(@Param("module") String module,
                               @Param("topic") String topic,
                               @Param("partitionNo") int partitionNo,
                               @Param("kafkaOffset") long kafkaOffset,
                               @Param("partitionOffsetsJson") String partitionOffsetsJson);
}
