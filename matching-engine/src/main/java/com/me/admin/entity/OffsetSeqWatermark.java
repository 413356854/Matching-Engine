package com.me.admin.entity;

import com.baomidou.mybatisplus.annotation.IdType;
import com.baomidou.mybatisplus.annotation.TableId;
import com.baomidou.mybatisplus.annotation.TableName;

/**
 * offset-seq 消费水位表 {@code tb_offset_seq}。
 *
 * <p>admin 模块消费 {@code me.order.offset-seq-batch} / {@code me.account.offset-seq-batch}
 * 时，每个 poll 批次只取最后一条记录，按 {@code module} 覆盖更新。一行同时记录：
 * <ul>
 *   <li>这条 offset-seq 记录的位置信息：{@code topic}、{@code partition_no}、
 *       {@code kafka_offset}、{@code entry_count}；</li>
 *   <li>该模块当前全部水位：{@code op_seq}（orderSeq / accountSeq）、
 *       {@code AccountSeqWatermarks} 的 flowId / 六条链路序号，以及
 *       {@code OrderSeqWatermarks} 的四条链路序号。不适用于当前模块的列写 0。</li>
 * </ul>
 *
 * <p>快照恢复用 {@code op_seq} 选择「不晚于已归档操作序号」的最近快照，其余水位列供
 * 运维诊断 / 对账确认。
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

    /** 归档时模块当前的操作序列号水位（orderSeq / accountSeq）。 */
    private long opSeq;

    /** 账户资金流水序号水位；order 模块为 0。 */
    private long flowId;

    /** 账户接收系统充提序号水位；order 模块为 0。 */
    private long recvDepositSeq;

    /** 账户发送系统充提结果序号水位；order 模块为 0。 */
    private long sendDepositResultSeq;

    /** 账户接收委托冻结序号水位；order 模块为 0。 */
    private long recvFreezeSeq;

    /** 账户发送委托冻结回执序号水位；order 模块为 0。 */
    private long sendFreezeAckSeq;

    /** 账户接收委托清算序号水位；order 模块为 0。 */
    private long recvSettleSeq;

    /** 账户发送委托清算回执序号水位；order 模块为 0。 */
    private long sendSettleAckSeq;

    /** 委托发送冻结命令序号水位；account 模块为 0。 */
    private long sendFreezeSeq;

    /** 委托接收冻结回执序号水位；account 模块为 0。 */
    private long recvFreezeAckSeq;

    /** 委托发送清算命令序号水位；account 模块为 0。 */
    private long sendSettleSeq;

    /** 委托接收清算回执序号水位；account 模块为 0。 */
    private long recvSettleAckSeq;

    /** 记录内的映射条数。 */
    private Integer entryCount;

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

    public long getFlowId() {
        return flowId;
    }

    public void setFlowId(long flowId) {
        this.flowId = flowId;
    }

    public long getRecvDepositSeq() {
        return recvDepositSeq;
    }

    public void setRecvDepositSeq(long recvDepositSeq) {
        this.recvDepositSeq = recvDepositSeq;
    }

    public long getSendDepositResultSeq() {
        return sendDepositResultSeq;
    }

    public void setSendDepositResultSeq(long sendDepositResultSeq) {
        this.sendDepositResultSeq = sendDepositResultSeq;
    }

    public long getRecvFreezeSeq() {
        return recvFreezeSeq;
    }

    public void setRecvFreezeSeq(long recvFreezeSeq) {
        this.recvFreezeSeq = recvFreezeSeq;
    }

    public long getSendFreezeAckSeq() {
        return sendFreezeAckSeq;
    }

    public void setSendFreezeAckSeq(long sendFreezeAckSeq) {
        this.sendFreezeAckSeq = sendFreezeAckSeq;
    }

    public long getRecvSettleSeq() {
        return recvSettleSeq;
    }

    public void setRecvSettleSeq(long recvSettleSeq) {
        this.recvSettleSeq = recvSettleSeq;
    }

    public long getSendSettleAckSeq() {
        return sendSettleAckSeq;
    }

    public void setSendSettleAckSeq(long sendSettleAckSeq) {
        this.sendSettleAckSeq = sendSettleAckSeq;
    }

    public long getSendFreezeSeq() {
        return sendFreezeSeq;
    }

    public void setSendFreezeSeq(long sendFreezeSeq) {
        this.sendFreezeSeq = sendFreezeSeq;
    }

    public long getRecvFreezeAckSeq() {
        return recvFreezeAckSeq;
    }

    public void setRecvFreezeAckSeq(long recvFreezeAckSeq) {
        this.recvFreezeAckSeq = recvFreezeAckSeq;
    }

    public long getSendSettleSeq() {
        return sendSettleSeq;
    }

    public void setSendSettleSeq(long sendSettleSeq) {
        this.sendSettleSeq = sendSettleSeq;
    }

    public long getRecvSettleAckSeq() {
        return recvSettleAckSeq;
    }

    public void setRecvSettleAckSeq(long recvSettleAckSeq) {
        this.recvSettleAckSeq = recvSettleAckSeq;
    }

    public Integer getEntryCount() {
        return entryCount;
    }

    public void setEntryCount(Integer entryCount) {
        this.entryCount = entryCount;
    }

    public String getPartitionOffsetsJson() {
        return partitionOffsetsJson;
    }

    public void setPartitionOffsetsJson(String partitionOffsetsJson) {
        this.partitionOffsetsJson = partitionOffsetsJson;
    }
}
