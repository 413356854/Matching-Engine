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
 * {@code batch}，落同一分区），交给模块 committer 在本包资金流水等业务输出之后直接
 * 发送（不等待 broker-ack；按包等 ack 会堵住单线程 committer 并拖慢吞吐）。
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
        // 紧随本包业务输出直接发送；不等 broker-ack（等待会堵住单线程 committer）。
        output.sendDeferredBatchMessage(topic, offsets, AccountOffsetSeqBatch::new);
    }
}
