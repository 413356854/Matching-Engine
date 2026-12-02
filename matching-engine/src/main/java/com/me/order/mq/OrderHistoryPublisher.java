package com.me.order.mq;

import com.me.kafka.BatchOutput;
import com.me.shared.order.OrderHistoryBatch;
import com.me.shared.order.OrderHistoryEvent;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

/**
 * 把进入终态的委托（撤单 / 撮合完成）按 symbol 分组写入 {@code me.order.history-batch}：
 * 每个 symbol 一条 {@link OrderHistoryBatch} 批量消息，key=symbol
 * （超过 2000 条时由 {@link BatchOutput} 拆成多条）。
 *
 * <p>记录写入当前批次的 {@link BatchOutput}，由模块 committer 按 FIFO 统一发送；
 * 撤单历史与撮合产生的历史都走同一条 committer 队列。
 */
@Component
public class OrderHistoryPublisher {

    private final String topic;

    public OrderHistoryPublisher(
            @Value("${app.kafka.topics.order-history}") String topic) {
        this.topic = topic;
    }

    /**
     * 把本批进入终态的委托（撤单 / 撮合完成）按 symbol 分组，追加到
     * {@link BatchOutput}；不直接发 Kafka，由 order committer 统一发送。
     */
    public void bufferHistory(BatchOutput output, List<OrderHistoryEvent> events) {
        if (events == null || events.isEmpty()) {
            return;
        }
        Map<String, List<OrderHistoryEvent>> bySymbol = new LinkedHashMap<>();
        for (OrderHistoryEvent event : events) {
            bySymbol.computeIfAbsent(event.symbol(), ignored -> new ArrayList<>()).add(event);
        }
        bySymbol.forEach((symbol, batch) ->
                output.sendBatchMessage(topic, symbol, batch, OrderHistoryBatch::new));
    }
}
