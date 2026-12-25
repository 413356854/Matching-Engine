package com.exchange.order.matching.orderbook;

import static org.assertj.core.api.Assertions.assertThat;

import com.exchange.common.market.Side;
import com.exchange.order.matching.orderpool.Order;
import com.exchange.order.matching.orderpool.OrderPool;
import org.junit.jupiter.api.Test;

class OrderBookTest {

    private final OrderPool pool = new OrderPool(64);
    private final OrderBook book = new OrderBook(pool, 64);
    private long nextId = 1;

    private Order order(long price, long quantity, Side side) {
        Order order = pool.acquire();
        order.orderId = nextId++;
        order.userId = 1;
        order.price = price;
        order.quantity = quantity;
        order.side = side.code();
        return order;
    }

    @Test
    void keepsBidsDescendingAndAsksAscending() {
        Order bid1 = order(100L, 10L, Side.BUY);
        Order bid2 = order(102L, 20L, Side.BUY);
        Order ask1 = order(105L, 30L, Side.SELL);
        Order ask2 = order(103L, 40L, Side.SELL);
        book.addOrder(bid1);
        book.addOrder(bid2);
        book.addOrder(ask1);
        book.addOrder(ask2);

        assertThat(book.bestBidPrice()).isEqualTo(102L);
        assertThat(book.bestBidQuantity()).isEqualTo(20L);
        assertThat(book.bestAskPrice()).isEqualTo(103L);
        assertThat(book.bestAskQuantity()).isEqualTo(40L);
        assertThat(book.bidLevelCount()).isEqualTo(2);
        assertThat(book.askLevelCount()).isEqualTo(2);
        assertThat(book.bidPriceAt(0)).isEqualTo(102L);
        assertThat(book.bidPriceAt(1)).isEqualTo(100L);
        assertThat(book.askPriceAt(0)).isEqualTo(103L);
        assertThat(book.askPriceAt(1)).isEqualTo(105L);
    }

    @Test
    void maintainsFifoInsidePriceLevel() {
        Order first = order(100L, 10L, Side.BUY);
        Order second = order(100L, 20L, Side.BUY);
        book.addOrder(first);
        book.addOrder(second);
        PriceLevel level = book.bestBidLevel();
        assertThat(level.orderCount).isEqualTo(2);
        assertThat(level.totalQuantity).isEqualTo(30L);
        assertThat(level.headOrderSlot).isEqualTo(first.slot);
        assertThat(level.tailOrderSlot).isEqualTo(second.slot);
        assertThat(pool.get(first.slot).nextSlot).isEqualTo(second.slot);
        assertThat(pool.get(second.slot).prevSlot).isEqualTo(first.slot);
    }

    @Test
    void cancellingHeadMiddleTailKeepsLevelConsistent() {
        Order a = order(100L, 10L, Side.BUY);
        Order b = order(100L, 20L, Side.BUY);
        Order c = order(100L, 30L, Side.BUY);
        book.addOrder(a);
        book.addOrder(b);
        book.addOrder(c);

        book.removeOrder(b);
        assertThat(book.bestBidLevel().orderCount).isEqualTo(2);
        assertThat(book.bestBidLevel().totalQuantity).isEqualTo(40L);
        assertThat(pool.get(a.slot).nextSlot).isEqualTo(c.slot);
        assertThat(pool.get(c.slot).prevSlot).isEqualTo(a.slot);

        book.removeOrder(a);
        assertThat(book.bestBidLevel().headOrderSlot).isEqualTo(c.slot);
        assertThat(book.bestBidLevel().totalQuantity).isEqualTo(30L);

        book.removeOrder(c);
        assertThat(book.bestBidPrice()).isEqualTo(-1L);
        assertThat(book.bidLevelCount()).isZero();
    }

    @Test
    void removesEmptyLevelAndReusesStorage() {
        Order bid = order(100L, 10L, Side.BUY);
        Order ask = order(101L, 10L, Side.SELL);
        book.addOrder(bid);
        book.addOrder(ask);
        book.removeOrder(bid);
        book.removeOrder(ask);
        assertThat(book.bidLevelCount()).isZero();
        assertThat(book.askLevelCount()).isZero();

        Order again = order(99L, 5L, Side.BUY);
        book.addOrder(again);
        assertThat(book.bestBidPrice()).isEqualTo(99L);
    }

    @Test
    void fillOrderReducesLevelQuantityAndRemovesWhenFilled() {
        Order bid = order(100L, 10L, Side.BUY);
        book.addOrder(bid);
        book.fillOrder(bid, 4L);
        assertThat(bid.filledQuantity).isEqualTo(4L);
        assertThat(book.bestBidQuantity()).isEqualTo(6L);
        book.fillOrder(bid, 6L);
        assertThat(bid.isFilled()).isTrue();
        assertThat(book.bestBidPrice()).isEqualTo(-1L);
    }

    @Test
    void aggregatesLevelQuantityAndTracksVersionOnAddRemoveAndFill() {
        long initialVersion = book.version();
        Order first = order(100L, 10L, Side.BUY);
        Order second = order(100L, 15L, Side.BUY);
        Order third = order(100L, 20L, Side.BUY);
        book.addOrder(first);
        book.addOrder(second);
        book.addOrder(third);

        // 入档累加：同价三笔挂单聚合为 45，订单数 3。
        PriceLevel level = book.bestBidLevel();
        assertThat(level.totalQuantity).isEqualTo(45L);
        assertThat(level.orderCount).isEqualTo(3);
        assertThat(book.version()).isGreaterThan(initialVersion);

        long beforeFill = book.version();
        // 撮合减量：部分成交只减数量，不减订单数。
        book.fillOrder(first, 4L);
        assertThat(book.bestBidLevel().totalQuantity).isEqualTo(41L);
        assertThat(book.bestBidLevel().orderCount).isEqualTo(3);
        assertThat(book.version()).isGreaterThan(beforeFill);

        long beforeRemove = book.version();
        // 出档累减：撤单后扣减该笔剩余数量并减少订单数。
        book.removeOrder(second);
        assertThat(book.bestBidLevel().totalQuantity).isEqualTo(26L);
        assertThat(book.bestBidLevel().orderCount).isEqualTo(2);
        assertThat(book.version()).isGreaterThan(beforeRemove);

        long beforeCompleteFill = book.version();
        book.fillOrder(first, 6L);
        assertThat(book.bestBidLevel().totalQuantity).isEqualTo(20L);
        assertThat(book.bestBidLevel().orderCount).isEqualTo(1);
        assertThat(book.version()).isGreaterThan(beforeCompleteFill);

        book.fillOrder(third, 20L);
        assertThat(book.bidLevelCount()).isZero();
        assertThat(book.bestBidPrice()).isEqualTo(-1L);
    }
}