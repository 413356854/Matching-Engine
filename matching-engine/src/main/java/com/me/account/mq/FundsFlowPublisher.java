package com.me.account.mq;

import com.me.kafka.BatchOutput;
import com.me.shared.event.FundsFlowBatch;
import com.me.shared.event.FundsFlowEvent;
import java.util.List;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

/**
 * 把账户批次产生的资金流水封装成一条 {@link FundsFlowBatch} 发往 {@code me.funds-batch}。
 *
 * <p>key 使用交易对 symbol（与下单/撮合批量消息一致），按 symbol 分区：同一 symbol 的
 * 流水落在同一分区并保持批次顺序。账户命令（充值等）没有 symbol 时，使用本批第一条
 * 流水的 currency 作为 key。
 *
 * <p>整批只产生一条消息，不再按 userId 二次拆分；记录写入当前批次的 {@link BatchOutput}，
 * 由模块 committer 统一发送，失败进入 fatal。
 */
@Component
public class FundsFlowPublisher {

    private final String topic;

    public FundsFlowPublisher(@Value("${app.kafka.topics.funds-flow}") String topic) {
        this.topic = topic;
    }

    /** 整批流水封装成一条 FundsFlowBatch；key=symbol，无 symbol 时用 currency。 */
    public void bufferFlows(BatchOutput output, String symbol, List<FundsFlowEvent> events) {
        if (events == null || events.isEmpty()) {
            return;
        }
        String key = symbol;
        if (key == null || key.isBlank()) {
            key = events.get(0).currency();
        }
        output.send(topic, key == null || key.isBlank() ? BatchOutput.BATCH_KEY : key,
                new FundsFlowBatch(events));
    }

    /** 账户命令等没有 symbol 的路径。 */
    public void bufferFlows(BatchOutput output, List<FundsFlowEvent> events) {
        bufferFlows(output, null, events);
    }
}
