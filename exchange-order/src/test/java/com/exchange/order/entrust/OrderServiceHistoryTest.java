package com.exchange.order.entrust;

import static org.assertj.core.api.Assertions.assertThat;

import com.exchange.common.api.OrderRequest;
import com.exchange.common.context.OrderLaneContext;
import com.exchange.common.history.HistorySink;
import com.exchange.common.history.HistoryStats;
import com.exchange.common.history.TradeHistoryRecord;
import com.exchange.common.market.OrderStatus;
import com.exchange.common.market.Side;
import com.exchange.order.entrust.impl.OrderServiceImpl;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

/** 历史出口契约：成交走专用成交历史出口，拒绝走通用 HistorySink；委托快照不再逐条发布。 */
class OrderServiceHistoryTest {

    private static final int SYMBOL = 1;

    private final List<String> events = new ArrayList<>();
    private final List<TradeHistoryRecord> trades = new ArrayList<>();

    private final HistorySink sink = new HistorySink() {
        @Override
        public void onTrade(long tradeId, int symbolId, long price, long quantity, long amount,
                            long takerOrderId, long makerOrderId, byte takerSide, long executedAtMicros) {
            events.add("TRADE:" + tradeId + ":price=" + price + ":qty=" + quantity
                    + ":amount=" + amount + ":taker=" + takerOrderId + ":maker=" + makerOrderId);
        }

        @Override
        public void onOrder(long orderId, long userId, int symbolId, byte side, byte status,
                            long price, long quantity, long filledQuantity, long remainingQuantity,
                            long createdAtMicros, long updatedAtMicros) {
            events.add("ORDER:" + orderId + ":status=" + OrderStatus.of(status).name()
                    + ":filled=" + filledQuantity + ":remaining=" + remainingQuantity);
        }

        @Override
        public void onReject(long orderId, long userId, int symbolId, byte side, byte reason,
                             long price, long quantity, long failedAtMicros) {
            events.add("REJECT:" + orderId + ":reason=" + reason);
        }

        @Override
        public void onFundsFlow(long userId, int accountId, byte op, long orderId, long tradeId,
                                long amount, long availableAfter, long frozenAfter, long occurredAtMicros) {
            events.add("FUNDS:" + userId);
        }

        @Override
        public HistoryStats stats() {
            return HistoryStats.EMPTY;
        }
    };

    private static final class NoopAccountPort implements AsyncAccountPort {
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

    private final OrderService service = new OrderServiceImpl(
            new NoopAccountPort(),
            Map.of(SYMBOL, new OrderService.EngineSpec(1_024, 1_024, 0, 1)), sink,
            OrderHistorySink.NOOP,
            (OrderLaneContext context, long tradeId, int symbolId, long price, long quantity,
                    long amount, long takerOrderId, long makerOrderId,
                    byte takerSide, long executedAtMicros) ->
                    trades.add(new TradeHistoryRecord(
                            tradeId, symbolId, price, quantity, amount,
                            takerOrderId, makerOrderId, takerSide, executedAtMicros)));

    private static OrderRequest request(
            long orderId, long userId, byte side, long price, long quantity) {
        return new OrderRequest(
                orderId, userId, SYMBOL, side, (byte) 0, price, quantity, "c-" + orderId, 1L);
    }

    /** 提交并立即回成功冻结回执，触发冻结成功后的撮合。 */
    private void submitAndAck(OrderRequest request) {
        service.submitAsync(request, request.orderId());
        service.onFreezeAck(
                request.orderId(), request.orderId(), request.userId(),
                request.symbolId(), AsyncAccountPort.OK);
    }

    @Test
    void tradesUseDedicatedHistorySinkWithoutOrderSnapshots() {
        submitAndAck(request(1L, 10L, Side.SELL.code(), 100L, 10L));
        assertThat(events).noneMatch(event -> event.startsWith("ORDER:"));
        assertThat(trades).isEmpty();

        submitAndAck(request(2L, 20L, Side.BUY.code(), 100L, 4L));

        assertThat(trades).singleElement().satisfies(trade -> {
            assertThat(trade.symbolId()).isEqualTo(SYMBOL);
            assertThat(trade.price()).isEqualTo(100L);
            assertThat(trade.quantity()).isEqualTo(4L);
            assertThat(trade.amount()).isEqualTo(400L);
            assertThat(trade.takerOrderId()).isEqualTo(2L);
            assertThat(trade.makerOrderId()).isEqualTo(1L);
            assertThat(trade.takerSide()).isEqualTo(Side.BUY.code());
            assertThat(trade.executedAtMicros()).isPositive();
        });
        assertThat(events).noneMatch(event -> event.startsWith("TRADE:"));
        assertThat(events).noneMatch(event -> event.startsWith("ORDER:"));
    }

    @Test
    void rejectedOrderIsPublishedWithReason() {
        OrderRequest rejected = request(3L, 10L, Side.BUY.code(), 100L, 1L);
        service.submitAsync(rejected, rejected.orderId());
        service.onFreezeAck(
                rejected.orderId(), rejected.orderId(), rejected.userId(),
                rejected.symbolId(), AsyncAccountPort.INSUFFICIENT_FUNDS);

        assertThat(events).contains("REJECT:3:reason=3");
        assertThat(events).noneMatch(event -> event.startsWith("ORDER:3"));
    }

    @Test
    void cancelDoesNotPublishOrderSnapshot() {
        submitAndAck(request(4L, 10L, Side.SELL.code(), 101L, 5L));
        service.cancelAsync(4L, 10L, SYMBOL, 44L);

        assertThat(events).isEmpty();
    }

    @Test
    void unknownCancelIsIgnored() {
        service.cancelAsync(999L, 10L, SYMBOL, 49L);

        assertThat(events).isEmpty();
    }
}
