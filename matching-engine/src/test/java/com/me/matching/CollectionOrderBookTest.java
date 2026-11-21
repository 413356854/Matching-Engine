package com.me.matching;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.me.matching.dto.MatchResult;
import com.me.matching.entity.BookOrder;
import com.me.matching.entity.Trade;
import com.me.matching.service.impl.CollectionOrderBook;
import com.me.matching.vo.DepthSnapshot;
import com.me.shared.money.Amounts;
import com.me.shared.order.OrderPlacedEvent;
import com.me.shared.order.OrderSide;
import com.me.shared.order.OrderType;
import java.time.Instant;
import java.util.List;
import org.junit.jupiter.api.Test;

/**
 * 撮合内核热路径：价格-时间优先、限价穿越、部分成交、市价 IOC、预算约束、粉尘与撤单。
 */
class CollectionOrderBookTest {

    private static final String SYMBOL = "BTC-USDT";
    private static final int PRICE_SCALE = 2;
    private static final int BASE_RAW_SCALE = 8;
    private static final int QUOTE_RAW_SCALE = 6;
    private static final long ONE_BTC = 100_000_000L;

    private final CollectionOrderBook book = new CollectionOrderBook(SYMBOL);

    @Test
    void priceTimePriorityAcrossLevelsAndFifoWithinLevel() {
        // 卖盘：id1 @ 10,100 先挂；id2 @ 10,000；id3 @ 10,000（同价 FIFO）。
        assertRested(book.place(limitSell(1, 1_010_000L, ONE_BTC)));
        assertRested(book.place(limitSell(2, 1_000_000L, ONE_BTC)));
        assertRested(book.place(limitSell(3, 1_000_000L, ONE_BTC)));

        MatchResult result = book.place(limitBuy(4, 1_020_000L, 250_000_000L));

        assertEquals(List.of(2L, 3L, 1L),
                result.trades().stream().map(Trade::makerOrderId).toList());
        assertEquals(List.of(1_000_000L, 1_000_000L, 1_010_000L),
                result.trades().stream().map(Trade::price).toList());
        assertEquals(List.of(ONE_BTC, ONE_BTC, 50_000_000L),
                result.trades().stream().map(Trade::quantity).toList());
        assertEquals(List.of(10_000_000_000L, 10_000_000_000L, 5_050_000_000L),
                result.trades().stream().map(Trade::amount).toList());
        assertEquals(0L, result.remainingQuantity());
        assertFalse(result.remainingRested());
        assertTrue(result.closedOrderIds().isEmpty());
    }

    @Test
    void limitBuyStopsAtItsLimitAndRestsRemainder() {
        book.place(limitSell(1, 1_000_000L, ONE_BTC));

        MatchResult result = book.place(limitBuy(2, 1_000_000L, 2 * ONE_BTC));

        assertEquals(1, result.trades().size());
        assertEquals(1_000_000L, result.trades().get(0).price());
        assertEquals(10_000_000_000L, result.trades().get(0).amount());
        assertEquals(ONE_BTC, result.remainingQuantity());
        assertTrue(result.remainingRested());

        assertEquals(0, book.limitOrderCount(OrderSide.SELL));
        assertEquals(1, book.limitOrderCount(OrderSide.BUY));
        DepthSnapshot depth = book.depth(10);
        assertNotNull(depth.bestBid());
        assertEquals(1_000_000L, depth.bestBid().longValue());
        assertEquals(ONE_BTC, depth.bids().get(0).quantity());
    }

    @Test
    void partialFillLeavesMakerAtSameFifoPosition() {
        book.place(limitSell(1, 1_000_000L, 150_000_000L));

        MatchResult first = book.place(limitBuy(2, 1_000_000L, ONE_BTC));
        assertEquals(1, first.trades().size());
        assertEquals(ONE_BTC, first.trades().get(0).quantity());
        assertEquals(1, book.limitOrderCount(OrderSide.SELL));

        MatchResult second = book.place(limitBuy(3, 1_000_000L, 50_000_000L));
        assertEquals(1, second.trades().size());
        assertEquals(1L, second.trades().get(0).makerOrderId());
        assertEquals(50_000_000L, second.trades().get(0).quantity());
        assertEquals(0, book.limitOrderCount(OrderSide.SELL));
    }

    @Test
    void marketBuyNeverRestsAndStopsAtBudget() {
        book.place(limitSell(1, 1_000_000L, ONE_BTC));
        book.place(limitSell(2, 1_100_000L, ONE_BTC));

        long budget = 10_000_000_000L; // 恰好买入 1 BTC @ 10,000
        MatchResult result = book.place(marketBuy(3, 2 * ONE_BTC, budget));

        assertEquals(1, result.trades().size());
        assertEquals(1L, result.trades().get(0).makerOrderId());
        assertEquals(ONE_BTC, result.trades().get(0).quantity());
        assertEquals(budget, result.trades().get(0).amount());
        assertTrue(result.remainingQuantity() > 0);
        assertFalse(result.remainingRested());
        assertEquals(0, book.limitOrderCount(OrderSide.BUY));
    }

    @Test
    void marketSellMatchesBidsAndIocsRemainder() {
        book.place(limitBuy(1, 1_000_000L, ONE_BTC));

        MatchResult result = book.place(marketSell(2, 2 * ONE_BTC));

        assertEquals(1, result.trades().size());
        assertEquals(1L, result.trades().get(0).makerOrderId());
        assertEquals(ONE_BTC, result.trades().get(0).quantity());
        assertEquals(10_000_000_000L, result.trades().get(0).amount());
        assertEquals(ONE_BTC, result.remainingQuantity());
        assertFalse(result.remainingRested());
        assertEquals(0, book.limitOrderCount(OrderSide.BUY));
    }

    @Test
    void marketOrderWithEmptyBookIsFullyIoc() {
        MatchResult sell = book.place(marketSell(1, ONE_BTC));
        assertTrue(sell.trades().isEmpty());
        assertEquals(ONE_BTC, sell.remainingQuantity());
        assertFalse(sell.remainingRested());

        MatchResult buy = book.place(marketBuy(2, ONE_BTC, 10_000_000_000L));
        assertTrue(buy.trades().isEmpty());
        assertEquals(ONE_BTC, buy.remainingQuantity());
        assertFalse(buy.remainingRested());

        DepthSnapshot depth = book.depth(10);
        assertTrue(depth.bids().isEmpty());
        assertTrue(depth.asks().isEmpty());
    }

    @Test
    void partiallyFilledMakerThatBecomesDustIsClosed() {
        // 价格 0.01、数量 0.00010001 BTC：自身金额 = 1，可挂单。
        assertRested(book.place(limitSell(1, 1L, 10_001L)));

        // 吃掉 10,000 个最小单位后，maker 剩余 1 个最小单位，金额 floor = 0 -> 关闭。
        MatchResult result = book.place(limitBuy(2, 1L, 10_000L));

        assertEquals(1, result.trades().size());
        assertEquals(10_000L, result.trades().get(0).quantity());
        assertEquals(List.of(1L), result.closedOrderIds());
        assertEquals(0, book.limitOrderCount(OrderSide.SELL));
    }

    @Test
    void cancelRemovesOrderAndEmptyPriceLevel() {
        book.place(limitBuy(1, 1_000_000L, ONE_BTC));

        BookOrder removed = book.cancel(1L, OrderSide.BUY, OrderType.LIMIT, 1_000_000L);
        assertNotNull(removed);
        assertEquals(ONE_BTC, removed.remainingQuantity());

        assertNull(book.cancel(1L, OrderSide.BUY, OrderType.LIMIT, 1_000_000L));
        assertTrue(book.depth(10).bids().isEmpty());
        assertNull(book.cancel(2L, OrderSide.BUY, OrderType.MARKET, 0L));
    }

    @Test
    void depthAggregatesQuantityAndOrderCountPerLevel() {
        book.place(limitBuy(1, 1_000_000L, ONE_BTC));
        book.place(limitBuy(2, 1_000_000L, 2 * ONE_BTC));
        book.place(limitBuy(3, 990_000L, 3 * ONE_BTC));

        DepthSnapshot depth = book.depth(10);

        assertEquals(2, depth.bids().size());
        assertEquals(1_000_000L, depth.bids().get(0).price());
        assertEquals(3 * ONE_BTC, depth.bids().get(0).quantity());
        assertEquals(2, depth.bids().get(0).orderCount());
        assertEquals(990_000L, depth.bids().get(1).price());
        assertEquals(3 * ONE_BTC, depth.bids().get(1).quantity());
        assertEquals(1, depth.bids().get(1).orderCount());
        assertNotNull(depth.bestBid());
        assertEquals(1_000_000L, depth.bestBid().longValue());
        assertNull(depth.bestAsk());
    }

    private static void assertRested(MatchResult result) {
        assertTrue(result.remainingRested(), () -> "expected order to rest: " + result);
    }

    private static OrderPlacedEvent limitBuy(long id, long price, long quantity) {
        return limit(id, OrderSide.BUY, price, quantity);
    }

    private static OrderPlacedEvent limitSell(long id, long price, long quantity) {
        return limit(id, OrderSide.SELL, price, quantity);
    }

    private static OrderPlacedEvent limit(long id, OrderSide side, long price, long quantity) {
        long frozenAmount = side == OrderSide.BUY
                ? Amounts.ceilAmount(price, quantity,
                        PRICE_SCALE, BASE_RAW_SCALE, QUOTE_RAW_SCALE)
                : quantity;
        return new OrderPlacedEvent(
                id, 1_000L + id, SYMBOL, side, OrderType.LIMIT, price, quantity,
                side == OrderSide.BUY ? "USDT" : "BTC", frozenAmount, Instant.EPOCH,
                PRICE_SCALE, BASE_RAW_SCALE, QUOTE_RAW_SCALE);
    }

    private static OrderPlacedEvent marketBuy(long id, long quantity, long budget) {
        return new OrderPlacedEvent(
                id, 1_000L + id, SYMBOL, OrderSide.BUY, OrderType.MARKET, 0L, quantity,
                "USDT", budget, Instant.EPOCH,
                PRICE_SCALE, BASE_RAW_SCALE, QUOTE_RAW_SCALE);
    }

    private static OrderPlacedEvent marketSell(long id, long quantity) {
        return new OrderPlacedEvent(
                id, 1_000L + id, SYMBOL, OrderSide.SELL, OrderType.MARKET, 0L, quantity,
                "BTC", quantity, Instant.EPOCH,
                PRICE_SCALE, BASE_RAW_SCALE, QUOTE_RAW_SCALE);
    }
}
