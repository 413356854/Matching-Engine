package com.me.admin.entity;

import com.baomidou.mybatisplus.annotation.IdType;
import com.baomidou.mybatisplus.annotation.TableId;
import com.baomidou.mybatisplus.annotation.TableName;

/**
 * offset-seq 消费水位表 {@code tb_offset_seq}。
 *
 * <p>admin 模块消费 {@code me.order.offset-seq-batch} / {@code me.account.offset-seq-batch}
 * 时，每个 poll 批次只取最后一条有效记录，按 {@code module} 覆盖更新。一行记录：
 * <ul>
 *   <li>这条 offset-seq 记录的位置信息：{@code topic}、{@code partition_no}、
 *       {@code kafka_offset}；</li>
 *   <li>{@code op_seq}：记录内最后一条映射的 orderSeq / accountSeq；</li>
 *   <li>order 行的输入回溯游标 {@code partition_offsets_json}。</li>
 * </ul>
 *
 * <p>链路序号水位不落本表：快照 payload 的 {@code OrderLinkSeqSnapshot} /
 * {@code AccountLinkSeqSnapshot} 在快照切点记录，并在快照恢复时还原。
 *
 * <p>offset-seq 由模块 committer 在本包业务输出之后直接发送，<b>不等待</b> broker-ack
 * （按包等 ack 会堵住单线程 committer、压低吞吐）。因此 {@code op_seq} 只是归档提示，
 * 不保证该序号之前的业务输出都已被 broker 确认；恢复以 WAL + 快照为准。
 */
@TableName("tb_offset_seq")
public class OffsetSeqWatermark {

    @TableId(type = IdType.AUTO)
    private Long id;

    /** 模块：order / account。 */
    private String module;

    /** offset-seq topic。 */
    private String topic;

    /** 最后一条记录的 Kafka 分区。 */
    private Integer partitionNo;

    /** 最后一条记录的 Kafka offset。 */
    private Long kafkaOffset;

    /** 最后一条 offset-seq 映射的操作序列号（orderSeq / accountSeq）。 */
    private long opSeq;

    /**
     * order 行：按输入 topic/partition 累计的已应用最大 offset（JSON）。
     *
     * <p>结构见 {@code com.me.kafka.OrderInputOffsets}；account 行为 null。
     */
    private String partitionOffsetsJson;

    public Long getId() {
        return id;
    }

    public void setId(Long id) {
        this.id = id;
    }

    public String getModule() {
        return module;
    }

    public void setModule(String module) {
        this.module = module;
    }

    public String getTopic() {
        return topic;
    }

    public void setTopic(String topic) {
        this.topic = topic;
    }

    public Integer getPartitionNo() {
        return partitionNo;
    }

    public void setPartitionNo(Integer partitionNo) {
        this.partitionNo = partitionNo;
    }

    public Long getKafkaOffset() {
        return kafkaOffset;
    }

    public void setKafkaOffset(Long kafkaOffset) {
        this.kafkaOffset = kafkaOffset;
    }

    public long getOpSeq() {
        return opSeq;
    }

    public void setOpSeq(long opSeq) {
        this.opSeq = opSeq;
    }

    public String getPartitionOffsetsJson() {
        return partitionOffsetsJson;
    }

    public void setPartitionOffsetsJson(String partitionOffsetsJson) {
        this.partitionOffsetsJson = partitionOffsetsJson;
    }
}
