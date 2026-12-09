package com.me.account.mq;

import com.me.account.dto.AccountOffsetSeq;
import com.me.account.dto.AccountOffsetSeqBatch;
import com.me.account.dto.AccountOperationResult;
import com.me.kafka.BatchOutput;
import java.util.List;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

/**
 * 把「账户输入 → accountSeq」的映射发往 {@code me.account.offset-seq-batch}。
 *
 * <p>账户输入已全部走 Aeron：映射元素里的 Kafka topic/partition/offset 留白，改为记录
 * {@code accountSeq} 与输入 {@code linkSeq}。整批映射封装成一条批量消息（固定 key
 * {@code batch}，落同一分区），交给模块 committer 的两段式通道：等同包资金流水等
 * 业务输出全部 broker-ack 后再发送。
 */
@Component
public class AccountOffsetSeqPublisher {

    private final String topic;

    public AccountOffsetSeqPublisher(
            @Value("${app.kafka.topics.account-offset-seq}") String topic) {
        this.topic = topic;
    }

    /** 没有 Aeron 输入（理论上不会发生）时跳过；不直接发 Kafka，由 committer 统一发送。 */
    public void bufferOffsets(BatchOutput output, AccountOperationResult result) {
        bufferOffsets(output, result.offsets());
    }

    /** 并行 apply 的完成回调没有结果对象，直接传本批的映射列表。 */
    public void bufferOffsets(BatchOutput output, List<AccountOffsetSeq> offsets) {
        if (offsets == null || offsets.isEmpty()) {
            return;
        }
        // 两段式：等同包业务输出 broker-ack 后再发 offset-seq。
        output.sendDeferredBatchMessage(topic, offsets, AccountOffsetSeqBatch::new);
    }
}
