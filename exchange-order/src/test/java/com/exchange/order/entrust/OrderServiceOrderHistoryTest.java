package com.exchange.order.entrust;

import static org.assertj.core.api.Assertions.assertThat;

import com.exchange.common.api.OrderRequest;
import com.exchange.common.context.OrderLaneContext;
import com.exchange.common.notify.OrderNotificationRecord;
import com.exchange.common.history.HistorySink;
import com.exchange.common.history.OrderHistoryRecord;
import com.exchange.common.history.TradeHistoryRecord;
import com.exchange.common.market.OrderStatus;
import com.exchange.common.market.Side;
import com.exchange.order.entrust.impl.OrderServiceImpl;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

/** 委托完结后进入委托历史出口：只发一次，成交双方、撤单与拒绝都覆盖。 */
class OrderServiceOrderHistoryTest {

    private static final int SYMBOL = 1;

    private static final class NoopAsyncAccount implements AsyncAccountPort {
        @Override
        public void freeze(
                long userId, long orderId, long freezeId, int symbolId, int accountId, long amount) {
        }

        @Override
        public void release(long userId, long orderId, int accountId, long amount) {
        }

        @Override
        public void settleFill(
                long userId, long tradeId, long orderId,
                int debitAccountId, long debitAmount, int creditAccountId, long creditAmount) {
        }
    }

    private final List<OrderHistoryRecord> history = new ArrayList<>();
    private final OrderHistorySink historySink =
            (OrderLaneContext context, long orderId, long userId, int symbolId, byte side,
                    byte status, long price, long quantity, long filledQuantity,
                    long remainingQuantity, long createdAtMicros, long updatedAtMicros) ->
                    history.add(new OrderHistoryRecord(
                            orderId, userId, symbolId, side, status, price, quantity,
                            filledQuantity, remainingQuantity, createdAtMicros, updatedAtMicros));
    private final RecordingNotificationSink notifications = new RecordingNotificationSink();
    private final OrderService service = new OrderServiceImpl(
            new NoopAsyncAccount(),
            Map.of(SYMBOL, new OrderService.EngineSpec(1_024, 1_024, 0, 1)),
            HistorySink.NOOP,
            historySink,
            TradeHistorySink.NOOP,
            notifications);
    private long nextCorrelation = 1_000L;

    private static OrderRequest request(
            long orderId, long userId, Side side, long price, long quantity) {
        return new OrderRequest(
                orderId, userId, SYMBOL, side.code(), (byte) 0,
                price, quantity, "c-" + orderId, 1L);
    }

    private OrderHistoryRecord only(long orderId) {
        return history.stream().filter(r -> r.orderId() == orderId).findFirst().orElseThrow();
    }

    /** 提交并立即回成功冻结回执，返回该委托的通知快照。 */
    private OrderNotificationRecord submitAndAck(OrderRequest request) {
        long correlationId = ++nextCorrelation;
        service.submitAsync(request, correlationId);
        service.onFreezeAck(
                request.orderId(), request.orderId(), request.userId(),
                request.symbolId(), AsyncAccountPort.OK);
        return notifications.byOrder.get(request.orderId());
    }

    @Test
    void archivesBothSidesWhenMakerAndTakerFill() throws Exception {
        assertThat(submitAndAck(request(1L, 10L, Side.SELL, 100L, 10L)).status())
                .isEqualTo(OrderStatus.NEW.code());
        assertThat(history).isEmpty();
        assertThat(mapField(service, "orders")).containsOnlyKeys(1L);

        submitAndAck(request(2L, 20L, Side.BUY, 100L, 4L));
        assertThat(history).extracting(OrderHistoryRecord::orderId).containsExactly(2L);
        // 吃单完全成交后立即离开活动委托表；仍部分成交的 maker 留在表内等待后续成交。
        assertThat(mapField(service, "orders")).containsOnlyKeys(1L);

        submitAndAck(request(3L, 30L, Side.BUY, 100L, 6L));

        assertThat(history).extracting(OrderHistoryRecord::orderId)
                .containsExactly(2L, 3L, 1L);
        // maker 补满成交与 taker 完全成交的同一条成交路径都会移除活动订单。
        assertThat(mapField(service, "orders")).isEmpty();
        OrderHistoryRecord maker = only(1L);
        assertThat(maker.status()).isEqualTo(OrderStatus.FILLED.code());
        assertThat(maker.filledQuantity()).isEqualTo(10L);
        assertThat(maker.remainingQuantity()).isZero();
        assertThat(maker.side()).isEqualTo(Side.SELL.code());
        assertThat(maker.userId()).isEqualTo(10L);
        assertThat(maker.createdAtMicros()).isPositive();
        assertThat(maker.updatedAtMicros()).isGreaterThanOrEqualTo(maker.createdAtMicros());
        assertThat(only(2L).filledQuantity()).isEqualTo(4L);
        assertThat(only(3L).filledQuantity()).isEqualTo(6L);
    }

    @Test
    void archivesPartiallyFilledCanceledOrderWithItsFilledQuantity() throws Exception {
        submitAndAck(request(10L, 10L, Side.SELL, 100L, 10L));
        submitAndAck(request(11L, 20L, Side.BUY, 100L, 4L));
        long correlationId = ++nextCorrelation;
        service.cancelAsync(10L, 10L, SYMBOL, correlationId);
        OrderNotificationRecord canceled = notifications.byOrder.get(10L);

        assertThat(canceled.status()).isEqualTo(OrderStatus.CANCELED.code());
        OrderHistoryRecord archived = only(10L);
        assertThat(archived.status()).isEqualTo(OrderStatus.CANCELED.code());
        assertThat(archived.filledQuantity()).isEqualTo(4L);
        assertThat(archived.remainingQuantity()).isEqualTo(6L);
        assertThat(history).filteredOn(r -> r.orderId() == 10L).hasSize(1);
        // 撤单终态同样离开活动委托表；已完全成交的 11 也已移除。
        assertThat(mapField(service, "orders")).doesNotContainKeys(10L, 11L);
    }

    @Test
    void freezeRejectedOrderIsArchivedOnceWithRejectedStatus() throws Exception {
        long correlationId = ++nextCorrelation;
        OrderRequest rejected = request(20L, 10L, Side.BUY, 100L, 2L);
        service.submitAsync(rejected, correlationId);
        service.onFreezeAck(
                rejected.orderId(), rejected.orderId(), rejected.userId(),
                rejected.symbolId(), AsyncAccountPort.INSUFFICIENT_FUNDS);
        OrderNotificationRecord result = notifications.byOrder.get(20L);

        assertThat(result.status()).isEqualTo(OrderStatus.REJECTED.code());
        assertThat(history).singleElement().satisfies(record -> {
            assertThat(record.orderId()).isEqualTo(20L);
            assertThat(record.status()).isEqualTo(OrderStatus.REJECTED.code());
            assertThat(record.filledQuantity()).isZero();
            assertThat(record.remainingQuantity()).isEqualTo(2L);
        });
        assertThat(mapField(service, "orders")).doesNotContainKey(20L);
    }

    @Test
    void loadTestFlagDoesNotChangeFilledOrderRemovalTradeHistoryOrArchiving() throws Exception {
        String key = "loadtest.mainchain.enabled";
        String previous = System.getProperty(key);
        System.setProperty(key, "true");
        List<OrderHistoryRecord> loadTestHistory = new ArrayList<>();
        List<TradeHistoryRecord> loadTestTrades = new ArrayList<>();
        OrderService asyncService = new OrderServiceImpl(
                new NoopAsyncAccount(),
                Map.of(SYMBOL, new OrderService.EngineSpec(1_024, 1_024, 0, 1)),
                HistorySink.NOOP,
                (OrderLaneContext context, long orderId, long userId, int symbolId, byte side,
                        byte status, long price, long quantity, long filledQuantity,
                        long remainingQuantity, long createdAtMicros, long updatedAtMicros) ->
                        loadTestHistory.add(new OrderHistoryRecord(
                                orderId, userId, symbolId, side, status, price, quantity,
                                filledQuantity, remainingQuantity,
                                createdAtMicros, updatedAtMicros)),
                (OrderLaneContext context, long tradeId, int symbolId, long price, long quantity,
                        long amount, long takerOrderId, long makerOrderId,
                        byte takerSide, long executedAtMicros) ->
                        loadTestTrades.add(new TradeHistoryRecord(
                                tradeId, symbolId, price, quantity, amount,
                                takerOrderId, makerOrderId, takerSide, executedAtMicros)));
        try {
            asyncService.submitAsync(request(1L, 10L, Side.SELL, 100L, 10L), 101L);
            asyncService.onFreezeAck(1L, 1L, 10L, SYMBOL, AsyncAccountPort.OK);
            asyncService.submitAsync(request(2L, 20L, Side.BUY, 100L, 10L), 102L);
            asyncService.onFreezeAck(2L, 2L, 20L, SYMBOL, AsyncAccountPort.OK);

            assertThat(loadTestHistory)
                    .extracting(OrderHistoryRecord::orderId)
                    .containsExactlyInAnyOrder(1L, 2L);
            assertThat(loadTestHistory).allSatisfy(record -> {
                assertThat(record.status()).isEqualTo(OrderStatus.FILLED.code());
                assertThat(record.filledQuantity()).isEqualTo(10L);
                assertThat(record.remainingQuantity()).isZero();
            });
            assertThat(loadTestTrades).singleElement().satisfies(trade -> {
                assertThat(trade.price()).isEqualTo(100L);
                assertThat(trade.quantity()).isEqualTo(10L);
                assertThat(trade.amount()).isEqualTo(1_000L);
                assertThat(trade.takerOrderId()).isEqualTo(2L);
                assertThat(trade.makerOrderId()).isEqualTo(1L);
            });
            // 压测开关只允许在 history 服务跳过 QuestDB insert；OrderService 不能有其它分支。
            // FILLED 已是成交/完结历史，orders 不再保留。
            assertThat(mapField(asyncService, "orders")).doesNotContainKeys(1L, 2L);
        } finally {
            if (previous == null) {
                System.clearProperty(key);
            } else {
                System.setProperty(key, previous);
            }
        }
    }

    @SuppressWarnings("unchecked")
    private static Map<Long, ?> mapField(OrderService service, String name) throws Exception {
        java.lang.reflect.Field field = OrderServiceImpl.class.getDeclaredField(name);
        field.setAccessible(true);
        return (Map<Long, ?>) field.get(service);
    }
}
