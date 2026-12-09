package com.me.order.mq;

import com.me.kafka.BatchOutput;
import com.me.order.dto.OrderOffsetSeqBatch;
import com.me.order.dto.OrderOperationResult;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

/**
 * 把「委托输入消费记录 → orderSeq」的映射发往 {@code me.order.offset-seq-batch}。
 *
 * <p>{@link com.me.order.service.OrderOperationService} 按输入顺序为每条 Kafka 输入记录
 * 分配独立序号，并把（topic / partition / offset）与该序号配对；这里把整批映射封装成
 * <b>一条</b>批量消息（固定 key {@code batch}，落同一分区），交给模块 committer 在本包
 * 业务输出之后直接发送（不等待 broker-ack；按包等 ack 会堵住单线程 committer）。
 *
 * <p>备份快照恢复后回溯 Kafka 消息时，按 {@code orderSeq} 顺序重放输入消息，
 * 并用快照水位过滤已经执行过的记录。
 */
@Component
public class OrderOffsetSeqPublisher {

    private final String topic;

    public OrderOffsetSeqPublisher(
            @Value("${app.kafka.topics.order-offset-seq}") String topic) {
        this.topic = topic;
    }

    /**
     * 把本批 Kafka 输入记录 → orderSeq 的映射追加到 {@link BatchOutput}，供快照恢复
     * 按序回溯；没有 Kafka 输入时跳过。这里不直接发 Kafka，由 order committer 统一发送。
     */
    public void bufferOffsets(BatchOutput output, OrderOperationResult result) {
        if (result.offsets().isEmpty()) {
            return;
        }
        // 紧随本包业务输出直接发送；不等 broker-ack（等待会堵住单线程 committer）。
        output.sendDeferredBatchMessage(topic, result.offsets(), OrderOffsetSeqBatch::new);
    }
}
