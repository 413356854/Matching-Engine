package com.me.account.mq;

import com.me.kafka.BatchOutput;
import com.me.seq.protocol.ModuleId;
import com.me.shared.event.SeqInfoManifest;
import java.time.Instant;
import java.util.Map;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

/**
 * 账户操作的序列 manifest：在业务流水输出之外，额外发送一条 {@code me.seq-info}。
 *
 * <p>manifest 与业务记录同批入队；当前 v1 不做「业务记录 broker-ack 后再发 manifest」的
 * 两段式提交，只用于完整性校验与对账。
 */
@Component
public class SeqInfoPublisher {

    private final String seqInfoTopic;
    private final String fundsFlowTopic;

    public SeqInfoPublisher(
            @Value("${app.kafka.topics.seq-info}") String seqInfoTopic,
            @Value("${app.kafka.topics.funds-flow}") String fundsFlowTopic) {
        this.seqInfoTopic = seqInfoTopic;
        this.fundsFlowTopic = fundsFlowTopic;
    }

    /**
     * 把本批账户操作（冻结 / 清算）产生的资金流水 manifest 追加到 {@link BatchOutput}；
     * 与资金流水同批入队，由模块 committer 统一发送。flowCount 为 0 时跳过。
     */
    public void bufferManifest(BatchOutput output, long opSeq, int flowCount) {
        if (flowCount <= 0) {
            return;
        }
        SeqInfoManifest manifest = new SeqInfoManifest(
                1,
                ModuleId.ACCOUNT.id(),
                opSeq,
                0,
                Map.of(fundsFlowTopic, flowCount),
                Map.of(fundsFlowTopic, (long) flowCount - 1),
                0L,
                Instant.now().toEpochMilli());
        output.send(seqInfoTopic, ModuleId.ACCOUNT.name(), manifest);
    }
}
