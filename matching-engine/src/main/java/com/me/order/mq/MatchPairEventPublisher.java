package com.me.order.mq;

import com.me.kafka.BatchOutput;
import com.me.shared.event.MatchPairBatch;
import com.me.shared.event.MatchPairEvent;
import java.util.List;
import java.util.Map;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

/**
 * 把进程内撮合产生的撮合对按 symbol 分组写入 {@code me.match-pair-batch}：
 * 每个 symbol 一条 {@link MatchPairBatch} 批量消息，key=symbol
 * （超过 2000 条时由 {@link BatchOutput} 拆成多条）。同一 symbol 的成交保持撮合顺序。
 *
 * <p>发送发生在冻结回执消费 runner 的事务内：与冻结回执 offset、双边结算命令同事务提交/回滚。
 */
@Component
public class MatchPairEventPublisher {

    private final String topic;

    public MatchPairEventPublisher(
            @Value("${app.kafka.topics.match-pair}") String topic) {
        this.topic = topic;
    }

    /**
     * 把本批撮合成交对（行情 K 线 / 用户成交归档的输入）按 symbol 分组，追加到
     * {@link BatchOutput}；不直接发 Kafka，由 order committer 统一发送。
     */
    public void bufferMatches(BatchOutput output, Map<String, List<MatchPairEvent>> eventsBySymbol) {
        eventsBySymbol.forEach((symbol, events) ->
                output.sendBatchMessage(topic, symbol, events, MatchPairBatch::new));
    }
}
