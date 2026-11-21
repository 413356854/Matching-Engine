package com.me.currency.mq;

import com.me.currency.ingress.OrderRejectionRecorder;
import com.me.kafka.KafkaRestPublisher;
import com.me.shared.order.OrderCommand;
import com.me.shared.order.OrderHistoryBatch;
import com.me.shared.order.OrderHistoryEvent;
import com.me.shared.order.OrderSide;
import com.me.shared.order.OrderStatus;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

/**
 * 把下单入口无法投递的命令写成 {@code REJECTED} 终态，走与正常终态相同的
 * {@code me.order.history-batch} → admin → QuestDB {@code ord_history} 归档链路。
 *
 * <p>命令在冻结前就被丢弃，因此 {@code filledQuantity = 0}、{@code frozenAmount = 0}、
 * {@code seq = 0}；{@code createdAt} / {@code finalAt} 取拒绝时间。同一批命令共用一个
 * {@code finalAt}，QuestDB 按 {@code (final_at, order_id)} DEDUP，重投不会产生重复行。
 *
 * <p>发送同步等待 broker ack：这是 ack 之后唯一的终态补偿，必须确定写入或确定失败；
 * 失败只记日志，不向上抛，避免把 ingress 聚合线程打挂。Kafka 整体不可用时拒绝事件
 * 同样发不出去，这是同一条链路的固有限制。
 */
@Component
public class OrderHistoryRejectionPublisher implements OrderRejectionRecorder {

    private static final Logger log =
            LoggerFactory.getLogger(OrderHistoryRejectionPublisher.class);

    private final KafkaRestPublisher publisher;
    private final String topic;

    public OrderHistoryRejectionPublisher(
            KafkaRestPublisher publisher,
            @Value("${app.kafka.topics.order-history}") String topic) {
        this.publisher = publisher;
        this.topic = topic;
    }

    @Override
    public void recordRejected(String symbol, List<OrderCommand> commands) {
        if (commands == null || commands.isEmpty()) {
            return;
        }
        Instant rejectedAt = Instant.now();
        List<OrderHistoryEvent> events = new ArrayList<>(commands.size());
        for (OrderCommand command : commands) {
            events.add(toRejectedEvent(command, rejectedAt));
        }
        try {
            publisher.send(topic, symbol, new OrderHistoryBatch(events));
        } catch (RuntimeException e) {
            log.error("failed to publish rejected order history: topic={}, symbol={}, size={}",
                    topic, symbol, events.size(), e);
        }
    }

    private static OrderHistoryEvent toRejectedEvent(OrderCommand command, Instant rejectedAt) {
        return new OrderHistoryEvent(
                command.orderId(),
                command.requestId(),
                command.userId(),
                command.symbol(),
                command.side(),
                command.type(),
                OrderStatus.REJECTED,
                command.price(),
                command.quantity(),
                0L,
                frozenCurrency(command),
                0L,
                command.priceScale(),
                command.baseRawScale(),
                command.quoteRawScale(),
                0L,
                rejectedAt,
                rejectedAt);
    }

    /**
     * 买单冻结计价币、卖单冻结基础币。symbol 由下单入口校验为 {@code BASE-QUOTE}；
     * 无法解析时返回 {@code null}，历史表允许该列为空。
     */
    private static String frozenCurrency(OrderCommand command) {
        String symbol = command.symbol();
        if (symbol == null || command.side() == null) {
            return null;
        }
        int dash = symbol.indexOf('-');
        if (dash <= 0 || dash != symbol.lastIndexOf('-') || dash == symbol.length() - 1) {
            return null;
        }
        return command.side() == OrderSide.BUY
                ? symbol.substring(dash + 1)
                : symbol.substring(0, dash);
    }
}
