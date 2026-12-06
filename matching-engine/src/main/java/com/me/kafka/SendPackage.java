package com.me.kafka;

import java.util.List;
import java.util.Map;
import org.apache.kafka.clients.consumer.ConsumerGroupMetadata;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;

/**
 * 一个 poll 批次的待提交输出包。
 *
 * <p>业务处理在模块锁内完成，输出消息先收集到本对象，再放入模块的 FIFO 队列；
 * 由唯一的 committer 线程按入队顺序执行 send（不等待 broker ack）。
 *
 * <p>runner / service 不等待发送结果：队列长度是唯一的在途窗口，committer 失败时
 * 进入全局 fatal，由外部监控重启整个进程。输入 offset 只记录诊断水位。
 *
 * <p>包内保存的是尚未序列化的 Java 对象，构造后不再修改；committer 是唯一的发送方。
 */
public final class SendPackage {

    private final String source;
    private final List<ProducerRecord<String, Object>> records;
    private final Map<TopicPartition, OffsetAndMetadata> offsets;
    private final ConsumerGroupMetadata groupMetadata;
    private final DurabilityGate gate;
    /** 本包输出对应的操作序号；0 表示未知（正常在线批次不按 opSeq 过滤）。 */
    private final long opSeq;

    public SendPackage(String source,
                       List<ProducerRecord<String, Object>> records,
                       Map<TopicPartition, OffsetAndMetadata> offsets,
                       ConsumerGroupMetadata groupMetadata,
                       DurabilityGate gate,
                       long opSeq) {
        this.source = source;
        this.records = List.copyOf(records);
        this.offsets = Map.copyOf(offsets);
        this.groupMetadata = groupMetadata;
        this.gate = gate;
        this.opSeq = opSeq;
    }

    /** 产生该包的 runner 名称，仅用于日志。 */
    public String source() {
        return source;
    }

    public List<ProducerRecord<String, Object>> records() {
        return records;
    }

    public Map<TopicPartition, OffsetAndMetadata> offsets() {
        return offsets;
    }

    public ConsumerGroupMetadata groupMetadata() {
        return groupMetadata;
    }

    /** 本包的持久化 gate；没有 gate 时返回 null。committer 通过 DurabilityGateService 查询水位并比较。 */
    public DurabilityGate gate() {
        return gate;
    }

    /**
     * 本包输出所属的操作序号。
     *
     * <p>回放路径一个输入批次只对应一个 opSeq，因此用它做「快照已覆盖输出」过滤；
     * 正常在线路径一个包可能合并多条输入，opSeq 固定为 0，不参与过滤。
     */
    public long opSeq() {
        return opSeq;
    }
}
