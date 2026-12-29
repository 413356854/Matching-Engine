package com.exchange.order.entrust;

import static org.assertj.core.api.Assertions.assertThat;

import com.exchange.common.api.OrderRequest;
import com.exchange.common.context.OrderLaneContext;
import com.exchange.common.notify.OrderNotificationRecord;
import com.exchange.common.history.HistorySink;
import com.exchange.common.history.OrderHistoryRecord;
import com.exchange.common.history.TradeHistoryRecord;
import com.exchange.common.market.OrderStatus;
import com.exchange.common.market.OrderType;
import com.exchange.common.market.RejectReason;
import com.exchange.common.market.Side;
import com.exchange.order.entrust.impl.OrderServiceImpl;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

/**
 * 撮合规则（以数量为基准）：限价 ceil 冻结 / floor 成交、微尘金额返还、
 * 市价 IOC 与金额驱动预算。
 */
class OrderServiceMatchingRulesTest {

    private static final int SYMBOL = 1;
    private static final int PRICE_SCALE = 2;
    private static final int BASE_RAW_SCALE = 8;
    private static final int QUOTE_RAW_SCALE = 6;
    private static final long ONE_BTC = 100_000_000L;

    private record FreezeCmd(long userId, long orderId, int accountId, long amount) {
    }

    private record ReleaseCmd(long userId, long orderId, int accountId, long amount) {
    }

    private record SettleCmd(
            long userId, long tradeId, long orderId,
            int debitAccountId, long debitAmount, int creditAccountId, long creditAmount) {
    }

    private static final class RecordingAccountPort implements AsyncAccountPort {
        final List<FreezeCmd> freezes = new ArrayList<>();
        final List<ReleaseCmd> releases = new ArrayList<>();
        final List<SettleCmd> settlements = new ArrayList<>();

        @Override
        public void freeze(
                long userId, long orderId, long freezeId, int symbolId, int accountId, long amount) {
            freezes.add(new FreezeCmd(userId, orderId, accountId, amount));
        }

        @Override
        public void release(long userId, long orderId, int accountId, long amount) {
            releases.add(new ReleaseCmd(userId, orderId, accountId, amount));
        }

        @Override
        public void settleFill(
                long userId, long tradeId, long orderId,
                int debitAccountId, long debitAmount, int creditAccountId, long creditAmount) {
            settlements.add(new SettleCmd(
                    userId, tradeId, orderId,
                    debitAccountId, debitAmount, creditAccountId, creditAmount));
        }
    }

    private final RecordingAccountPort account = new RecordingAccountPort();
    private final RecordingNotificationSink notifications = new RecordingNotificationSink();
    private final List<OrderHistoryRecord> orderHistory = new ArrayList<>();
    private final List<TradeHistoryRecord> tradeHistory = new ArrayList<>();
    private final OrderService service = new OrderServiceImpl(
            account,
            Map.of(SYMBOL, new OrderService.EngineSpec(
                    1_024, 1_024, 0, 1,
                    PRICE_SCALE, BASE_RAW_SCALE, QUOTE_RAW_SCALE)),
            HistorySink.NOOP,
            (OrderLaneContext context, long orderId, long userId, int symbolId, byte side,
                    byte status, long price, long quantity, long filledQuantity,
                    long remainingQuantity, long createdAtMicros, long updatedAtMicros) ->
                    orderHistory.add(new OrderHistoryRecord(
                            orderId, userId, symbolId, side, status, price, quantity,
                            filledQuantity, remainingQuantity, createdAtMicros, updatedAtMicros)),
            (OrderLaneContext context, long tradeId, int symbolId, long price, long quantity,
                    long amount, long takerOrderId, long makerOrderId,
                    byte takerSide, long executedAtMicros) ->
                    tradeHistory.add(new TradeHistoryRecord(
                            tradeId, symbolId, price, quantity, amount,
                            takerOrderId, makerOrderId, takerSide, executedAtMicros)),
            notifications);
    private long nextCorrelation = 1_000L;

    private static OrderRequest request(
            long orderId, long userId, Side side, OrderType type,
            long price, long quantity, long amount) {
        return new OrderRequest(
                orderId, userId, SYMBOL, side.code(), type.code(),
                price, quantity, "c-" + orderId, 1L, amount);
    }

    private static OrderRequest limit(
            long orderId, long userId, Side side, long price, long quantity) {
        return request(orderId, userId, side, OrderType.LIMIT, price, quantity, 0L);
    }

    private OrderNotificationRecord submitAndAck(OrderRequest request) {
        long correlationId = ++nextCorrelation;
        service.submitAsync(request, correlationId);
        service.onFreezeAck(
                request.orderId(), request.orderId(), request.userId(), SYMBOL,
                AsyncAccountPort.OK);
        return notifications.byOrder.get(request.orderId());
    }

    private OrderHistoryRecord historyOf(long orderId) {
        return orderHistory.stream()
                .filter(record -> record.orderId() == orderId)
                .findFirst()
                .orElseThrow();
    }

    @Test
    void limitBuyFreezesCeilAndTradeSettlesFloorWithDustRefund() {
        // 卖方 10_001 个最小单位 @ 1（priceScale=2, base=8, quote=6）。
        OrderNotificationRecord sell = submitAndAck(limit(1L, 10L, Side.SELL, 1L, 10_001L));
        assertThat(sell.rejectReason()).isEqualTo(RejectReason.NONE.code());
        assertThat(account.freezes.get(0)).isEqualTo(new FreezeCmd(10L, 1L, 0, 10_001L));

        // 买方按 ceil(1 × 10_001 / 10^4) = 2 冻结计价币。
        OrderNotificationRecord buy = submitAndAck(limit(2L, 20L, Side.BUY, 1L, 10_001L));
        assertThat(buy.rejectReason()).isEqualTo(RejectReason.NONE.code());
        assertThat(account.freezes.get(1)).isEqualTo(new FreezeCmd(20L, 2L, 1, 2L));

        // 成交金额按数量基准 floor(1 × 10_001 / 10^4) = 1；多冻结的 1 退回。
        assertThat(tradeHistory).singleElement().satisfies(trade -> {
            assertThat(trade.price()).isEqualTo(1L);
            assertThat(trade.quantity()).isEqualTo(10_001L);
            assertThat(trade.amount()).isEqualTo(1L);
        });
        assertThat(account.settlements).hasSize(2);
        assertThat(account.settlements.get(0)).isEqualTo(new SettleCmd(
                buy.userId(), tradeHistory.get(0).tradeId(), 2L, 1, 1L, 0, 10_001L));
        assertThat(account.settlements.get(1)).isEqualTo(new SettleCmd(
                sell.userId(), tradeHistory.get(0).tradeId(), 1L, 0, 10_001L, 1, 1L));
        assertThat(account.releases).containsExactly(new ReleaseCmd(20L, 2L, 1, 1L));
        assertThat(historyOf(1L).status()).isEqualTo(OrderStatus.FILLED.code());
        assertThat(historyOf(2L).status()).isEqualTo(OrderStatus.FILLED.code());
    }

    @Test
    void partiallyFilledMakerBecomingDustIsClosedAndRefundsFrozen() {
        submitAndAck(limit(11L, 10L, Side.SELL, 1L, 10_001L));
        // 买 10_000：成交金额 floor(10_000 / 10^4) = 1；maker 剩 1，金额 floor = 0 -> 微尘关闭。
        submitAndAck(limit(12L, 20L, Side.BUY, 1L, 10_000L));

        assertThat(tradeHistory).singleElement().satisfies(trade -> {
            assertThat(trade.quantity()).isEqualTo(10_000L);
            assertThat(trade.amount()).isEqualTo(1L);
        });
        // maker 已成交 10_000，剩余冻结 1 个基础币最小单位退回。
        assertThat(account.releases).containsExactly(new ReleaseCmd(10L, 11L, 0, 1L));
        OrderHistoryRecord maker = historyOf(11L);
        assertThat(maker.status()).isEqualTo(OrderStatus.CANCELED.code());
        assertThat(maker.filledQuantity()).isEqualTo(10_000L);
        assertThat(maker.remainingQuantity()).isEqualTo(1L);
        assertThat(historyOf(12L).status()).isEqualTo(OrderStatus.FILLED.code());
        assertThat(service.queryAdminOrders(SYMBOL, 0L, 0, 0, 20).orders()).isEmpty();
    }

    @Test
    void dustTakerRemainderDoesNotRestAndRefundsFrozen() {
        submitAndAck(limit(21L, 10L, Side.SELL, 1L, 10_000L));
        // 数量 1 的金额 floor = 0（微尘），不产生成交、不挂单；冻结的 1 计价币最小单位退回。
        submitAndAck(limit(22L, 20L, Side.BUY, 1L, 1L));

        assertThat(tradeHistory).isEmpty();
        assertThat(account.settlements).isEmpty();
        assertThat(account.releases).containsExactly(new ReleaseCmd(20L, 22L, 1, 1L));
        OrderHistoryRecord taker = historyOf(22L);
        assertThat(taker.status()).isEqualTo(OrderStatus.CANCELED.code());
        assertThat(taker.filledQuantity()).isZero();
        assertThat(taker.remainingQuantity()).isEqualTo(1L);
        // maker 仍挂在簿中等待后续成交。
        assertThat(service.queryAdminOrders(SYMBOL, 0L, 0, 0, 20).orders())
                .extracting(order -> order.orderId())
                .containsExactly(21L);
    }

    @Test
    void marketBuyMatchesByQuantityWithinBudgetAndRefundsUnusedBudget() {
        submitAndAck(limit(31L, 10L, Side.SELL, 1_000_000L, ONE_BTC));
        OrderNotificationRecord buy = submitAndAck(request(
                32L, 20L, Side.BUY, OrderType.MARKET, 0L, 2 * ONE_BTC, 15_000_000_000L));
        assertThat(buy.rejectReason()).isEqualTo(RejectReason.NONE.code());
        assertThat(account.freezes.get(1)).isEqualTo(new FreezeCmd(20L, 32L, 1, 15_000_000_000L));

        // 成交 1 BTC @ 1_000_000：金额 = floor(10^6 × 10^8 / 10^4) = 10^10；预算剩 5×10^9 退回。
        assertThat(tradeHistory).singleElement().satisfies(trade -> {
            assertThat(trade.quantity()).isEqualTo(ONE_BTC);
            assertThat(trade.amount()).isEqualTo(10_000_000_000L);
        });
        assertThat(account.releases).containsExactly(new ReleaseCmd(20L, 32L, 1, 5_000_000_000L));
        OrderHistoryRecord taker = historyOf(32L);
        assertThat(taker.status()).isEqualTo(OrderStatus.PARTIALLY_FILLED.code());
        assertThat(taker.filledQuantity()).isEqualTo(ONE_BTC);
        assertThat(taker.remainingQuantity()).isEqualTo(ONE_BTC);
        assertThat(historyOf(31L).status()).isEqualTo(OrderStatus.FILLED.code());
    }

    @Test
    void marketBuyCapsPartialFillAtAffordableQuantityAndStops() {
        submitAndAck(limit(41L, 10L, Side.SELL, 1_000_000L, 2 * ONE_BTC));
        // 预算恰好买 1 BTC：maker 2 BTC 只成交 1 BTC，剩余 1 BTC 继续挂单；taker IOC 收尾。
        submitAndAck(request(
                42L, 20L, Side.BUY, OrderType.MARKET, 0L, 2 * ONE_BTC, 10_000_000_000L));

        assertThat(tradeHistory).singleElement().satisfies(trade -> {
            assertThat(trade.quantity()).isEqualTo(ONE_BTC);
            assertThat(trade.amount()).isEqualTo(10_000_000_000L);
        });
        assertThat(account.releases).isEmpty();
        assertThat(historyOf(42L).status()).isEqualTo(OrderStatus.PARTIALLY_FILLED.code());
        assertThat(historyOf(42L).filledQuantity()).isEqualTo(ONE_BTC);
        assertThat(service.queryAdminOrders(SYMBOL, 0L, 0, 0, 20).orders())
                .singleElement()
                .satisfies(order -> {
                    assertThat(order.orderId()).isEqualTo(41L);
                    assertThat(order.status()).isEqualTo(OrderStatus.PARTIALLY_FILLED.code());
                    assertThat(order.remainingQuantity()).isEqualTo(ONE_BTC);
                });
    }

    @Test
    void marketSellMatchesBidsAndRefundsIocRemainder() {
        submitAndAck(limit(51L, 10L, Side.BUY, 1_000_000L, ONE_BTC));
        submitAndAck(request(
                52L, 20L, Side.SELL, OrderType.MARKET, 0L, ONE_BTC + ONE_BTC / 2, 0L));

        assertThat(account.freezes.get(1)).isEqualTo(new FreezeCmd(20L, 52L, 0, ONE_BTC + ONE_BTC / 2));
        assertThat(tradeHistory).singleElement().satisfies(trade -> {
            assertThat(trade.quantity()).isEqualTo(ONE_BTC);
            assertThat(trade.amount()).isEqualTo(10_000_000_000L);
        });
        assertThat(account.releases).containsExactly(new ReleaseCmd(20L, 52L, 0, ONE_BTC / 2));
        assertThat(historyOf(52L).status()).isEqualTo(OrderStatus.PARTIALLY_FILLED.code());
        assertThat(historyOf(51L).status()).isEqualTo(OrderStatus.FILLED.code());
    }

    @Test
    void rejectsInvalidMarketAndLimitCombinationsBeforeFreezing() {
        List<OrderRequest> invalid = List.of(
                request(61L, 10L, Side.BUY, OrderType.MARKET, 1L, 10L, 1_000L),
                request(62L, 10L, Side.BUY, OrderType.MARKET, 0L, 10L, 0L),
                request(63L, 10L, Side.SELL, OrderType.MARKET, 0L, 10L, 1L),
                request(64L, 10L, Side.BUY, OrderType.LIMIT, 1L, 10L, 1L),
                request(65L, 10L, Side.BUY, OrderType.LIMIT, 0L, 10L, 0L),
                new OrderRequest(66L, 10L, SYMBOL, Side.BUY.code(), (byte) 9, 1L, 10L, "c", 1L));
        for (OrderRequest request : invalid) {
            long correlationId = ++nextCorrelation;
            service.submitAsync(request, correlationId);
            OrderNotificationRecord result = notifications.byOrder.get(request.orderId());
            assertThat(result.status()).as("order %s", request.orderId())
                    .isEqualTo(OrderStatus.REJECTED.code());
            assertThat(result.rejectReason()).isEqualTo(RejectReason.INVALID_ORDER.code());
        }
        assertThat(account.freezes).isEmpty();
    }

    @Test
    void cancelOnMarketOrderIsUnknownBecauseMarketNeverRests() {
        submitAndAck(request(71L, 10L, Side.BUY, OrderType.MARKET, 0L, 10L, 1_000L));
        long correlationId = ++nextCorrelation;
        service.cancelAsync(71L, 10L, SYMBOL, correlationId);
        // 市价单在冻结回执内已完成 IOC 收尾并从活动委托移除，撤单被忽略。
        assertThat(notifications.byOrder).containsOnlyKeys(71L);
        assertThat(account.releases).containsExactly(new ReleaseCmd(10L, 71L, 1, 1_000L));
    }
}
