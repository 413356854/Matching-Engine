package com.exchange.admin.kafka;

import com.exchange.transport.sbe.MessageHeaderDecoder;
import com.exchange.transport.sbe.OrderUpdateDecoder;
import com.exchange.transport.sbe.TradeDecoder;
import java.nio.charset.StandardCharsets;
import java.time.LocalDateTime;
import org.agrona.concurrent.UnsafeBuffer;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

/**
 * Kafka audit consumer: at-least-once delivery lands in MySQL with primary-key idempotency.
 * Topics follow {@code mftp.<module>.<name>} (see plan section 4.8).
 */
@Component
@ConditionalOnProperty(name = "exchange.kafka.enabled", havingValue = "true")
public class KafkaAuditConsumer {

    private final JdbcClient jdbc;

    public KafkaAuditConsumer(JdbcClient jdbc) {
        this.jdbc = jdbc;
    }

    @KafkaListener(
            topics = "${exchange.kafka.topics.trade-fills:mftp.trade.fills}",
            groupId = "${exchange.kafka.consumer-groups.trade-fills:mftp.admin.audit.trade.v1}")
    public void onTrade(byte[] payload) {
        UnsafeBuffer buffer = new UnsafeBuffer(payload);
        MessageHeaderDecoder header = new MessageHeaderDecoder().wrap(buffer, 0);
        if (header.templateId() != TradeDecoder.TEMPLATE_ID) {
            return;
        }
        TradeDecoder decoder = new TradeDecoder().wrap(
                buffer, MessageHeaderDecoder.ENCODED_LENGTH, header.blockLength(), header.version());
        jdbc.sql("INSERT INTO trade_audit(trade_id, symbol, price, quantity, taker_order_id, "
                        + "maker_order_id, taker_side, created_at) "
                        + "VALUES (:tradeId, :symbol, :price, :quantity, :taker, :maker, :side, :createdAt) "
                        + "ON DUPLICATE KEY UPDATE trade_id = trade_id")
                .param("tradeId", decoder.tradeId())
                .param("symbol", "SYMBOL-" + decoder.symbolId())
                .param("price", decoder.price())
                .param("quantity", decoder.quantity())
                .param("taker", decoder.takerOrderId())
                .param("maker", decoder.makerOrderId())
                .param("side", decoder.takerSide().value())
                .param("createdAt", LocalDateTime.now())
                .update();
    }

    @KafkaListener(
            topics = "${exchange.kafka.topics.order-events:mftp.order.events}",
            groupId = "${exchange.kafka.consumer-groups.order-events:mftp.admin.audit.order.v1}")
    public void onOrderEvent(byte[] payload) {
        UnsafeBuffer buffer = new UnsafeBuffer(payload);
        MessageHeaderDecoder header = new MessageHeaderDecoder().wrap(buffer, 0);
        if (header.templateId() != OrderUpdateDecoder.TEMPLATE_ID) {
            return;
        }
        OrderUpdateDecoder decoder = new OrderUpdateDecoder().wrap(
                buffer, MessageHeaderDecoder.ENCODED_LENGTH, header.blockLength(), header.version());
        long quantity = decoder.filledQuantity() + decoder.remainingQuantity();
        jdbc.sql("INSERT INTO order_audit(order_id, account_id, symbol, side, price, quantity, "
                        + "filled_quantity, status, created_at, updated_at) "
                        + "VALUES (:orderId, :accountId, :symbol, 0, :price, :quantity, :filled, :status, "
                        + ":createdAt, :createdAt) "
                        + "ON DUPLICATE KEY UPDATE filled_quantity = VALUES(filled_quantity), "
                        + "status = VALUES(status), updated_at = VALUES(updated_at)")
                .param("orderId", decoder.orderId())
                .param("accountId", decoder.accountId())
                .param("symbol", "SYMBOL-" + decoder.symbolId())
                .param("price", decoder.price())
                .param("quantity", quantity)
                .param("filled", decoder.filledQuantity())
                .param("status", decoder.status().name())
                .param("createdAt", LocalDateTime.now())
                .update();
    }

    @KafkaListener(
            topics = "${exchange.kafka.topics.audit-operations:mftp.audit.operations}",
            groupId = "${exchange.kafka.consumer-groups.audit-operations:mftp.admin.audit.ops.v1}")
    public void onAuditOperation(byte[] payload) {
        String detail = new String(payload, StandardCharsets.UTF_8);
        jdbc.sql("INSERT INTO audit_log(actor, action, target, detail) "
                        + "VALUES ('kafka', 'audit.operation', 'mftp.audit.operations', :detail)")
                .param("detail", detail)
                .update();
    }
}
