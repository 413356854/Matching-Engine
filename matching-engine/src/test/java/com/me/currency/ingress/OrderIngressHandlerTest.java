package com.me.currency.ingress;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.me.shared.order.OrderCommand;
import com.me.shared.order.OrderSide;
import com.me.shared.order.OrderType;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import org.junit.jupiter.api.Test;

/**
 * 下单入口热路径：按 symbol 聚合、同 symbol 保序、定时 flush、发送失败后的拒绝落账。
 */
class OrderIngressHandlerTest {

    private static final String BTC = "BTC-USDT";
    private static final String ETH = "ETH-USDT";

    @Test
    void reachesBatchSizeFlushesAllSymbolsAndKeepsPerSymbolOrder() {
        RecordingSender sender = new RecordingSender();
        OrderIngressHandler handler = new OrderIngressHandler(
                properties(2, true, 0, 0), sender, new RecordingRejections());

        handler.onEvent(commandEvent(btc(1L)), 0L, false);
        handler.onEvent(commandEvent(eth(2L)), 1L, false);
        handler.onEvent(commandEvent(btc(3L)), 2L, false);

        assertEquals(2, sender.batches.size());
        assertEquals(BTC, sender.batches.get(0).symbol());
        assertEquals(List.of(1L, 3L), orderIds(sender.batches.get(0).commands()));
        assertEquals(ETH, sender.batches.get(1).symbol());
        assertEquals(List.of(2L), orderIds(sender.batches.get(1).commands()));
    }

    @Test
    void tickFlushesPendingCommandsWithoutReachingBatchSize() {
        RecordingSender sender = new RecordingSender();
        OrderIngressHandler handler = new OrderIngressHandler(
                properties(10, true, 0, 0), sender, new RecordingRejections());

        handler.onEvent(commandEvent(btc(1L)), 0L, false);
        handler.onEvent(commandEvent(eth(2L)), 1L, false);
        assertTrue(sender.batches.isEmpty());

        handler.onEvent(tickEvent(), 2L, false);

        assertEquals(2, sender.batches.size());
        assertEquals(List.of(1L), orderIds(sender.batches.get(0).commands()));
        assertEquals(List.of(2L), orderIds(sender.batches.get(1).commands()));
    }

    @Test
    void sendFailureRetriesThenRecordsRejectedBatch() {
        RecordingSender sender = new RecordingSender();
        sender.failure = new IllegalStateException("kafka unavailable");
        RecordingRejections rejections = new RecordingRejections();
        OrderIngressHandler handler = new OrderIngressHandler(
                properties(1, true, 1, 0), sender, rejections);

        handler.onEvent(commandEvent(btc(1L)), 0L, false);

        assertEquals(2, sender.attempts);
        assertEquals(1, rejections.rejected.size());
        assertEquals(BTC, rejections.rejected.get(0).symbol());
        assertEquals(List.of(1L), orderIds(rejections.rejected.get(0).commands()));
    }

    @Test
    void publishDisabledDrainsWithoutSendingOrRejecting() {
        RecordingSender sender = new RecordingSender();
        RecordingRejections rejections = new RecordingRejections();
        OrderIngressHandler handler = new OrderIngressHandler(
                properties(1, false, 0, 0), sender, rejections);

        handler.onEvent(commandEvent(btc(1L)), 0L, false);

        assertTrue(sender.batches.isEmpty());
        assertTrue(rejections.rejected.isEmpty());
    }

    @Test
    void stopBarrierFlushesPendingAndCompletesFuture() {
        RecordingSender sender = new RecordingSender();
        OrderIngressHandler handler = new OrderIngressHandler(
                properties(10, true, 0, 0), sender, new RecordingRejections());
        handler.onEvent(commandEvent(btc(1L)), 0L, false);

        CompletableFuture<Void> stopped = new CompletableFuture<>();
        OrderIngressEvent stop = new OrderIngressEvent();
        stop.setStop(stopped);
        handler.onEvent(stop, 1L, false);

        assertTrue(stopped.isDone());
        assertEquals(1, sender.batches.size());
        assertEquals(List.of(1L), orderIds(sender.batches.get(0).commands()));
    }

    private static OrderIngressProperties properties(int batchSize, boolean publishEnabled,
                                                     int sendRetries, long sendRetryBackoffMs) {
        return new OrderIngressProperties(
                1024, batchSize, 50L, publishEnabled, sendRetries, sendRetryBackoffMs);
    }

    private static OrderIngressEvent commandEvent(OrderCommand command) {
        OrderIngressEvent event = new OrderIngressEvent();
        event.set(command);
        return event;
    }

    private static OrderIngressEvent tickEvent() {
        OrderIngressEvent event = new OrderIngressEvent();
        event.setTick();
        return event;
    }

    private static OrderCommand btc(long orderId) {
        return command(orderId, BTC, 1L);
    }

    private static OrderCommand eth(long orderId) {
        return command(orderId, ETH, 2L);
    }

    private static OrderCommand command(long orderId, String symbol, long userId) {
        return new OrderCommand("req-" + orderId, orderId, userId, symbol,
                OrderSide.BUY, OrderType.LIMIT, 1_000_000L, 100_000_000L,
                2, 8, 6, 0L);
    }

    private static List<Long> orderIds(List<OrderCommand> commands) {
        return commands.stream().map(OrderCommand::orderId).toList();
    }

    private record SentBatch(String symbol, List<OrderCommand> commands) {
    }

    private static final class RecordingSender implements OrderBatchSender {

        private final List<SentBatch> batches = new ArrayList<>();
        private RuntimeException failure;
        private int attempts;

        @Override
        public void send(String symbol, List<OrderCommand> commands) {
            attempts++;
            if (failure != null) {
                throw failure;
            }
            batches.add(new SentBatch(symbol, List.copyOf(commands)));
        }
    }

    private static final class RecordingRejections implements OrderRejectionRecorder {

        private final List<SentBatch> rejected = new ArrayList<>();

        @Override
        public void recordRejected(String symbol, List<OrderCommand> commands) {
            rejected.add(new SentBatch(symbol, List.copyOf(commands)));
        }
    }
}
