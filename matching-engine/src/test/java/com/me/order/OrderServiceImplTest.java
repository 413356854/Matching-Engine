package com.me.order;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.me.account.dto.FundsCommand;
import com.me.account.dto.TradeSettlementCommand;
import com.me.order.dto.OrderApplyResult;
import com.me.order.dto.OrderCancelApplyResult;
import com.me.order.dto.OrderCancelContext;
import com.me.order.dto.OrderCancelPrepareResult;
import com.me.order.dto.OrderFreezeApplyResult;
import com.me.order.dto.OrderStateSnapshot;
import com.me.order.dto.OrderTradeApplyResult;
import com.me.order.service.impl.OrderServiceImpl;
import com.me.order.vo.OrderView;
import com.me.shared.event.FundsLogType;
import com.me.shared.event.OrderFreezeResultEvent;
import com.me.shared.event.TradeEvent;
import com.me.shared.money.Amounts;
import com.me.shared.order.OrderCommand;
import com.me.shared.order.OrderHistoryEvent;
import com.me.shared.order.OrderPlacedEvent;
import com.me.shared.order.OrderSide;
import com.me.shared.order.OrderStatus;
import com.me.shared.order.OrderType;
import java.time.Instant;
import org.junit.jupiter.api.Test;

/**
 * 委托状态机热路径：冻结金额、ACCEPTED→PAID 一次性、成交双边资金腿、退差、撤单解冻。
 */
class OrderServiceImplTest {

    private static final String SYMBOL = "BTC-USDT";
    private static final int PRICE_SCALE = 2;
    private static final int BASE_RAW_SCALE = 8;
    private static final int QUOTE_RAW_SCALE = 6;
    private static final long ONE_BTC = 100_000_000L;

    private final OrderServiceImpl orders = new OrderServiceImpl();
    private long nextOrderId = 10_000L;
    private long nextTradeId = 1L;

    @Test
    void limitBuyFreezesCeilAndLimitSellFreezesQuantity() {
        PlacedOrder buy = place(9_001L, OrderSide.BUY, OrderType.LIMIT,
                5_000_000L, 200_000_001L, 0L);
        long expectedFreeze = Amounts.ceilAmount(
                5_000_000L, 200_000_001L, PRICE_SCALE, BASE_RAW_SCALE, QUOTE_RAW_SCALE);
        OrderView buyView = orders.view(buy.orderId());

        assertEquals(OrderStatus.PAID, buyView.status());
        assertEquals(expectedFreeze, buyView.frozenAmount());
        assertEquals("USDT", buyView.frozenCurrency());
        assertEquals(Long.toString(buy.orderId()), buy.freeze().requestId());
        assertEquals(buy.orderId(), buy.freeze().refId().longValue());

        PlacedOrder sell = place(9_002L, OrderSide.SELL, OrderType.LIMIT,
                4_900_000L, ONE_BTC, 0L);
        OrderView sellView = orders.view(sell.orderId());
        assertEquals(ONE_BTC, sellView.frozenAmount());
        assertEquals("BTC", sellView.frozenCurrency());
    }

    @Test
    void applyRejectsInvalidCommandsBeforeSaving() {
        assertRejected(OrderSide.BUY, OrderType.LIMIT, 0L, ONE_BTC, 0L,
                "PRICE_REQUIRED_FOR_LIMIT");
        assertRejected(OrderSide.BUY, OrderType.LIMIT, 1_000_000L, 0L, 0L,
                "QUANTITY_INVALID");
        assertRejected(OrderSide.BUY, OrderType.MARKET, 0L, ONE_BTC, 0L,
                "AMOUNT_REQUIRED_FOR_MARKET_BUY");
        assertRejected(OrderSide.SELL, OrderType.MARKET, 0L, ONE_BTC, 1L,
                "AMOUNT_NOT_ALLOWED");
        assertRejected(OrderSide.BUY, OrderType.LIMIT, 1_000_000L, ONE_BTC, 1L,
                "AMOUNT_NOT_ALLOWED");
        assertRejected(OrderSide.BUY, OrderType.MARKET, 1L, ONE_BTC, 1_000_000L,
                "PRICE_NOT_ALLOWED_FOR_MARKET");
    }

    @Test
    void freezeSuccessMovesToPaidOnlyOnceAndMismatchedResultIsIgnored() {
        PlacedOrder order = place(9_001L, OrderSide.BUY, OrderType.LIMIT,
                5_000_000L, ONE_BTC, 0L);

        OrderFreezeApplyResult duplicate = orders.onFreezeResult(new OrderFreezeResultEvent(
                Long.toString(order.orderId()), order.orderId(), 9_001L, "USDT",
                order.freeze().amount(), true, null, Instant.now()), SYMBOL);
        assertFalse(duplicate.handled());
        assertNull(duplicate.placedEvent());

        OrderFreezeApplyResult mismatched = orders.onFreezeResult(new OrderFreezeResultEvent(
                "999999", order.orderId(), 9_001L, "USDT",
                order.freeze().amount(), true, null, Instant.now()), SYMBOL);
        assertFalse(mismatched.handled());
        assertNull(mismatched.placedEvent());
    }

    @Test
    void freezeFailureRemovesOrder() {
        long orderId = ++nextOrderId;
        String requestId = "req-" + orderId;
        OrderApplyResult applied = orders.apply(new OrderCommand(
                requestId, orderId, 9_001L, SYMBOL, OrderSide.BUY, OrderType.LIMIT,
                5_000_000L, ONE_BTC, PRICE_SCALE, BASE_RAW_SCALE, QUOTE_RAW_SCALE, 0L));
        assertTrue(applied.success());
        FundsCommand freeze = applied.freezeCommand();
        assertNotNull(freeze);
        assertNotNull(orders.findByRequestId(9_001L, requestId));

        OrderFreezeApplyResult rejected = orders.onFreezeResult(new OrderFreezeResultEvent(
                freeze.requestId(), freeze.refId(), freeze.userId(), freeze.currency(),
                freeze.amount(), false, "INSUFFICIENT_AVAILABLE_BALANCE", Instant.now()),
                SYMBOL);

        assertTrue(rejected.handled());
        assertNull(rejected.placedEvent());
        assertNull(orders.view(orderId));
        assertNull(orders.findByRequestId(9_001L, requestId));
    }

    @Test
    void onTradeBuildsBuyerAndSellerLegsAndRefundsPriceImprovement() {
        PlacedOrder buyer = place(9_001L, OrderSide.BUY, OrderType.LIMIT,
                5_000_000L, 2 * ONE_BTC, 0L);
        PlacedOrder seller = place(9_002L, OrderSide.SELL, OrderType.LIMIT,
                4_900_000L, 2 * ONE_BTC, 0L);

        long tradeAmount = 98_000_000_000L;
        TradeEvent trade = new TradeEvent(++nextTradeId, SYMBOL,
                seller.orderId(), buyer.orderId(), 9_002L, 9_001L, OrderSide.SELL,
                4_900_000L, 2 * ONE_BTC, tradeAmount, Instant.now());

        OrderTradeApplyResult result = orders.onTrade(trade);

        assertEquals(2, result.settlementCommands().size());
        assertEquals(2, result.historyEvents().size());

        TradeSettlementCommand buyerCommand = result.settlementCommands().get(0);
        assertEquals(3, buyerCommand.legs().size());
        assertLeg(buyerCommand, 9_001L, "USDT", FundsLogType.TRADE_SETTLE_OUT, tradeAmount);
        assertLeg(buyerCommand, 9_001L, "BTC", FundsLogType.TRADE_SETTLE_IN, 2 * ONE_BTC);
        assertLeg(buyerCommand, 9_001L, "USDT", FundsLogType.ORDER_UNFREEZE,
                2_000_000_000L);

        TradeSettlementCommand sellerCommand = result.settlementCommands().get(1);
        assertEquals(2, sellerCommand.legs().size());
        assertLeg(sellerCommand, 9_002L, "BTC", FundsLogType.TRADE_SETTLE_OUT, 2 * ONE_BTC);
        assertLeg(sellerCommand, 9_002L, "USDT", FundsLogType.TRADE_SETTLE_IN, tradeAmount);

        assertEquals(OrderStatus.FILLED, orders.view(buyer.orderId()).status());
        assertEquals(2 * ONE_BTC, orders.view(buyer.orderId()).filledQuantity());
        assertEquals(OrderStatus.FILLED, orders.view(seller.orderId()).status());
        assertEquals(2 * ONE_BTC, orders.view(seller.orderId()).filledQuantity());
    }

    @Test
    void completeRefundsUnusedFrozenForPartialFill() {
        PlacedOrder buyer = place(9_001L, OrderSide.BUY, OrderType.LIMIT,
                5_000_000L, 2 * ONE_BTC, 0L);
        PlacedOrder seller = place(9_002L, OrderSide.SELL, OrderType.LIMIT,
                4_900_000L, ONE_BTC, 0L);

        TradeEvent trade = new TradeEvent(++nextTradeId, SYMBOL,
                seller.orderId(), buyer.orderId(), 9_002L, 9_001L, OrderSide.SELL,
                4_900_000L, ONE_BTC, 49_000_000_000L, Instant.now());
        orders.onTrade(trade);

        assertEquals(OrderStatus.PARTIALLY_FILLED, orders.view(buyer.orderId()).status());
        assertEquals(ONE_BTC, orders.view(buyer.orderId()).filledQuantity());

        OrderTradeApplyResult completed = orders.complete(buyer.orderId(), SYMBOL);

        assertEquals(1, completed.settlementCommands().size());
        TradeSettlementCommand refund = completed.settlementCommands().get(0);
        assertEquals(1, refund.legs().size());
        assertLeg(refund, 9_001L, "USDT", FundsLogType.ORDER_UNFREEZE, 51_000_000_000L);

        assertEquals(1, completed.historyEvents().size());
        OrderHistoryEvent history = completed.historyEvents().get(0);
        assertEquals(OrderStatus.PARTIALLY_FILLED, history.status());
        assertEquals(ONE_BTC, history.filledQuantity());
        assertNotNull(history.finalAt());

        assertTrue(orders.complete(buyer.orderId(), SYMBOL).settlementCommands().isEmpty());
    }

    @Test
    void cancelRefundsRemainingFrozenAndIsIdempotent() {
        PlacedOrder order = place(9_001L, OrderSide.BUY, OrderType.LIMIT,
                5_000_000L, 2 * ONE_BTC, 0L);

        OrderCancelPrepareResult prepared =
                orders.prepareCancel(order.orderId(), 9_001L, SYMBOL);
        assertTrue(prepared.cancellable());
        OrderCancelContext context = prepared.context();
        assertTrue(orders.beginCancel(context).accepted());

        OrderCancelApplyResult applied = orders.applyCancel(context);

        assertTrue(applied.handled());
        assertEquals(100_000_000_000L, applied.refundAmount());
        assertEquals(1, applied.settlementCommands().size());
        assertLeg(applied.settlementCommands().get(0), 9_001L, "USDT",
                FundsLogType.ORDER_UNFREEZE, 100_000_000_000L);
        assertNotNull(applied.historyEvent());
        assertEquals(OrderStatus.CANCELED, applied.historyEvent().status());
        assertNotNull(applied.historyEvent().finalAt());

        assertFalse(orders.applyCancel(context).handled());
        assertFalse(orders.prepareCancel(order.orderId(), 9_001L, SYMBOL).cancellable());
    }

    @Test
    void snapshotRestoreRoundTripsOpenOrder() {
        PlacedOrder order = place(9_001L, OrderSide.BUY, OrderType.LIMIT,
                5_000_000L, ONE_BTC, 0L);

        OrderStateSnapshot snapshot = orders.snapshotState();
        assertEquals(1, snapshot.orders().size());
        assertTrue(snapshot.tradeSettlementIdGenerator() > 0);

        OrderServiceImpl restored = new OrderServiceImpl();
        restored.restoreState(snapshot);

        OrderView view = restored.view(order.orderId());
        assertNotNull(view);
        assertEquals(OrderStatus.PAID, view.status());
        assertEquals(ONE_BTC, view.quantity());
        assertEquals(order.freeze().amount(), view.frozenAmount());
        assertNotNull(restored.findByRequestId(9_001L, order.requestId()));
    }

    private PlacedOrder place(long userId, OrderSide side, OrderType type,
                              long price, long quantity, long amount) {
        long orderId = ++nextOrderId;
        String requestId = "req-" + orderId;
        OrderApplyResult applied = orders.apply(new OrderCommand(
                requestId, orderId, userId, SYMBOL, side, type, price, quantity,
                PRICE_SCALE, BASE_RAW_SCALE, QUOTE_RAW_SCALE, amount));
        assertTrue(applied.success(), () -> "apply rejected: " + applied.reason());

        FundsCommand freeze = applied.freezeCommand();
        assertNotNull(freeze);
        OrderFreezeApplyResult paid = orders.onFreezeResult(new OrderFreezeResultEvent(
                freeze.requestId(), freeze.refId(), freeze.userId(), freeze.currency(),
                freeze.amount(), true, null, Instant.now()), SYMBOL);
        assertTrue(paid.handled());
        assertNotNull(paid.placedEvent());
        return new PlacedOrder(orderId, requestId, paid.placedEvent(), freeze);
    }

    private void assertRejected(OrderSide side, OrderType type, long price, long quantity,
                                long amount, String expectedReason) {
        long orderId = ++nextOrderId;
        OrderApplyResult result = orders.apply(new OrderCommand(
                "req-" + orderId, orderId, 9_001L, SYMBOL, side, type, price, quantity,
                PRICE_SCALE, BASE_RAW_SCALE, QUOTE_RAW_SCALE, amount));

        assertFalse(result.success());
        assertEquals(expectedReason, result.reason());
        assertNull(result.freezeCommand());
        assertNull(orders.view(orderId));
    }

    private static void assertLeg(TradeSettlementCommand command, long userId,
                                  String currency, FundsLogType logType, long amount) {
        assertTrue(command.legs().stream().anyMatch(leg ->
                        leg.userId() == userId
                                && leg.currency().equals(currency)
                                && leg.logType() == logType
                                && leg.amount() == amount),
                () -> "missing leg " + userId + " " + currency + " " + logType + " "
                        + amount + " in " + command);
    }

    private record PlacedOrder(long orderId, String requestId,
                               OrderPlacedEvent event, FundsCommand freeze) {
    }
}
