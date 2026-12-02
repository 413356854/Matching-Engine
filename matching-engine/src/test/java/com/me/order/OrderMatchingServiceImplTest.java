package com.me.order;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.me.account.dto.FundsCommand;
import com.me.account.dto.TradeSettlementCommand;
import com.me.matching.dto.MatchResult;
import com.me.matching.service.MatchingEngine;
import com.me.order.dto.OrderApplyResult;
import com.me.order.dto.OrderCancelApplyResult;
import com.me.order.dto.OrderCancelContext;
import com.me.order.dto.OrderCancelMatchResult;
import com.me.order.dto.OrderMatchResult;
import com.me.order.dto.OrderMatchResult.Outcome;
import com.me.order.service.impl.OrderMatchingServiceImpl;
import com.me.order.service.impl.OrderServiceImpl;
import com.me.shared.event.OrderFreezeResultEvent;
import com.me.shared.order.OrderCommand;
import com.me.shared.order.OrderPlacedEvent;
import com.me.shared.order.OrderSide;
import com.me.shared.order.OrderStatus;
import com.me.shared.order.OrderType;
import java.time.Instant;
import java.util.List;
import org.junit.jupiter.api.Test;

/**
 * 撮合编排热路径：已支付委托 → 进程内撮合 → 成交清算；撤单 → 引擎移除 + 解冻。
 */
class OrderMatchingServiceImplTest {

    private static final String SYMBOL = "BTC-USDT";
    private static final int PRICE_SCALE = 2;
    private static final int BASE_RAW_SCALE = 8;
    private static final int QUOTE_RAW_SCALE = 6;
    private static final long ONE_BTC = 100_000_000L;

    private final OrderServiceImpl orders = new OrderServiceImpl();
    private final MatchingEngine engine = new MatchingEngine();
    private final OrderMatchingServiceImpl matching =
            new OrderMatchingServiceImpl(engine, orders);

    private long nextOrderId = 20_000L;

    @Test
    void matchBatchThenClearProducesTradeSettlementsAndHistory() {
        PlacedOrder maker = place(9_001L, OrderSide.SELL, 1_000_000L, ONE_BTC);
        PlacedOrder taker = place(9_002L, OrderSide.BUY, 1_000_000L, ONE_BTC);

        List<MatchResult> results = matching.matchBatch(
                List.of(maker.event(), taker.event()));

        assertEquals(2, results.size());
        assertTrue(results.get(0).remainingRested());
        assertEquals(0L, results.get(1).remainingQuantity());
        assertEquals(1, results.get(1).trades().size());

        OrderMatchResult makerClear = matching.clear(maker.event(), results.get(0));
        assertEquals(Outcome.MATCHED, makerClear.outcome());
        assertTrue(makerClear.matchPairEvents().isEmpty());
        assertTrue(makerClear.settlementCommands().isEmpty());

        OrderMatchResult takerClear = matching.clear(taker.event(), results.get(1));
        assertEquals(Outcome.MATCHED, takerClear.outcome());
        assertEquals(1, takerClear.matchPairEvents().size());
        assertEquals(2, takerClear.settlementCommands().size());
        assertEquals(2, takerClear.historyEvents().size());

        TradeSettlementCommand buyerCommand = takerClear.settlementCommands().get(0);
        assertEquals(2, buyerCommand.legs().size());
        assertEquals(9_002L, buyerCommand.legs().get(0).userId());
        assertEquals(10_000_000_000L, buyerCommand.legs().get(0).amount());

        assertEquals(OrderStatus.FILLED, orders.view(taker.orderId()).status());
        assertEquals(OrderStatus.FILLED, orders.view(maker.orderId()).status());
        assertTrue(engine.depth(SYMBOL, 10).bids().isEmpty());
        assertTrue(engine.depth(SYMBOL, 10).asks().isEmpty());
    }

    @Test
    void cancelRemovesRestingOrderAndRefundsFrozenFunds() {
        PlacedOrder order = place(9_001L, OrderSide.BUY, 1_000_000L, ONE_BTC);

        List<MatchResult> results = matching.matchBatch(List.of(order.event()));
        matching.clear(order.event(), results.get(0));
        assertFalse(engine.depth(SYMBOL, 10).bids().isEmpty());

        OrderCancelContext context = orders.prepareCancel(
                order.orderId(), 9_001L, SYMBOL).context();
        assertNotNull(context);

        List<OrderCancelMatchResult> canceled = matching.cancel(List.of(context));
        assertEquals(1, canceled.size());
        assertTrue(canceled.get(0).accepted());
        assertTrue(canceled.get(0).engineResult().removed());

        OrderCancelApplyResult applied = orders.applyCancel(context);
        assertTrue(applied.handled());
        assertEquals(10_000_000_000L, applied.refundAmount());
        assertEquals(OrderStatus.CANCELED, orders.view(order.orderId()).status());
        assertTrue(engine.depth(SYMBOL, 10).bids().isEmpty());
    }

    private PlacedOrder place(long userId, OrderSide side, long price, long quantity) {
        long orderId = ++nextOrderId;
        OrderApplyResult applied = orders.apply(new OrderCommand(
                "req-" + orderId, orderId, userId, SYMBOL, side, OrderType.LIMIT,
                price, quantity, PRICE_SCALE, BASE_RAW_SCALE, QUOTE_RAW_SCALE, 0L));
        assertTrue(applied.success(), () -> "apply rejected: " + applied.reason());

        FundsCommand freeze = applied.freezeCommand();
        assertNotNull(freeze);

        var paid = orders.onFreezeResult(new OrderFreezeResultEvent(
                freeze.requestId(), freeze.refId(), freeze.userId(), freeze.currency(),
                freeze.amount(), true, null, Instant.now()), SYMBOL);
        assertTrue(paid.handled());
        assertNotNull(paid.placedEvent());
        return new PlacedOrder(orderId, paid.placedEvent());
    }

    private record PlacedOrder(long orderId, OrderPlacedEvent event) {
    }
}
