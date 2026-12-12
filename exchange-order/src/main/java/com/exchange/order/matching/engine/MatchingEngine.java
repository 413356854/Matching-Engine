package com.exchange.order.matching.engine;

import com.exchange.common.market.OrderStatus;
import com.exchange.common.market.Side;
import com.exchange.order.matching.index.OrderIndex;
import com.exchange.order.matching.orderbook.OrderBook;
import com.exchange.order.matching.orderbook.PriceLevel;
import com.exchange.order.matching.orderpool.Order;
import com.exchange.order.matching.orderpool.OrderPool;

/**
 * Single-symbol, single-writer matching engine (phase 1).
 *
 * <p>Rules: limit orders only; price priority then time priority; trades execute at the
 * maker price. A modified order loses time priority and is re-submitted as a taker
 * (it may match immediately). A cancelled order is removed from the book.</p>
 *
 * <p>The engine performs no allocation after construction; see {@link TradeSink} for output.</p>
 */
public final class MatchingEngine {

    public static final byte SUBMIT_ACCEPTED = 0;
    public static final byte SUBMIT_REJECTED_INVALID = 1;
    public static final byte SUBMIT_REJECTED_DUPLICATE = 2;
    public static final byte SUBMIT_REJECTED_CAPACITY = 3;

    public static final byte CANCEL_ACCEPTED = 0;
    public static final byte CANCEL_UNKNOWN_ORDER = 1;

    public static final byte MODIFY_ACCEPTED = 0;
    public static final byte MODIFY_UNKNOWN_ORDER = 1;
    public static final byte MODIFY_INVALID = 2;

    private static final long TRADE_ID_SEQUENCE_MASK = 0x0000FFFFFFFFFFFFL;

    private final int symbolId;
    private final OrderPool pool;
    private final OrderIndex index;
    private final OrderBook book;
    private final TradeSink tradeSink;
    private long tradeSequence;
    private long orderSequence;

    public MatchingEngine(int symbolId, int orderCapacity, int levelCapacity, TradeSink tradeSink) {
        if (tradeSink == null) {
            throw new IllegalArgumentException("tradeSink must not be null");
        }
        this.symbolId = symbolId;
        this.pool = new OrderPool(orderCapacity);
        this.index = new OrderIndex(orderCapacity);
        this.book = new OrderBook(pool, levelCapacity);
        this.tradeSink = tradeSink;
    }

    public byte submitLimit(long orderId, long accountId, long price, long quantity, byte side) {
        if (orderId <= 0L || accountId <= 0L || price <= 0L || quantity <= 0L
                || (side != Side.BUY.code() && side != Side.SELL.code())) {
            return SUBMIT_REJECTED_INVALID;
        }
        if (index.contains(orderId)) {
            return SUBMIT_REJECTED_DUPLICATE;
        }
        Order order = pool.acquire();
        if (order == null) {
            return SUBMIT_REJECTED_CAPACITY;
        }
        order.orderId = orderId;
        order.accountId = accountId;
        order.price = price;
        order.quantity = quantity;
        order.symbolId = symbolId;
        order.side = side;
        order.status = OrderStatus.NEW.code();
        order.sequence = ++orderSequence;
        index.put(orderId, order.slot);

        matchTaker(order);

        if (order.remainingQuantity() > 0L) {
            if (!book.addOrder(order)) {
                throw new IllegalStateException("order book level capacity exhausted");
            }
            updateRestingStatus(order);
        } else {
            order.status = OrderStatus.FILLED.code();
            index.remove(orderId);
            pool.release(order.slot);
        }
        return SUBMIT_ACCEPTED;
    }

    public byte cancel(long orderId) {
        Order order = orderOf(orderId);
        if (order == null) {
            return CANCEL_UNKNOWN_ORDER;
        }
        book.removeOrder(order);
        order.status = OrderStatus.CANCELED.code();
        index.remove(orderId);
        pool.release(order.slot);
        return CANCEL_ACCEPTED;
    }

    public byte modify(long orderId, long newPrice, long newQuantity) {
        Order order = orderOf(orderId);
        if (order == null) {
            return MODIFY_UNKNOWN_ORDER;
        }
        if (newPrice <= 0L || newQuantity <= 0L || newQuantity <= order.filledQuantity) {
            return MODIFY_INVALID;
        }
        if (newPrice == order.price && newQuantity == order.quantity) {
            return MODIFY_ACCEPTED;
        }
        book.removeOrder(order);
        order.price = newPrice;
        order.quantity = newQuantity;
        matchTaker(order);
        if (order.remainingQuantity() > 0L) {
            if (!book.addOrder(order)) {
                throw new IllegalStateException("order book level capacity exhausted");
            }
            updateRestingStatus(order);
        } else {
            order.status = OrderStatus.FILLED.code();
            index.remove(orderId);
            pool.release(order.slot);
        }
        return MODIFY_ACCEPTED;
    }

    private void matchTaker(Order taker) {
        boolean bid = taker.side == Side.BUY.code();
        while (taker.remainingQuantity() > 0L) {
            PriceLevel level = bid ? book.bestAskLevel() : book.bestBidLevel();
            if (level == null) {
                return;
            }
            if (bid) {
                if (taker.price < level.price) {
                    return;
                }
            } else if (taker.price > level.price) {
                return;
            }
            int makerSlot = level.headOrderSlot;
            Order maker = pool.get(makerSlot);
            long fillQuantity = Math.min(taker.remainingQuantity(), maker.remainingQuantity());
            long tradePrice = maker.price;
            long tradeId = nextTradeId();

            taker.filledQuantity += fillQuantity;
            book.fillOrder(maker, fillQuantity);
            tradeSink.onTrade(
                    tradeId, symbolId, tradePrice, fillQuantity, taker.orderId, maker.orderId, taker.side);

            maker.status = maker.isFilled()
                    ? OrderStatus.FILLED.code()
                    : OrderStatus.PARTIALLY_FILLED.code();
            if (maker.isFilled()) {
                index.remove(maker.orderId);
                pool.release(maker.slot);
            }
        }
    }

    private void updateRestingStatus(Order order) {
        if (order.filledQuantity == 0L) {
            order.status = OrderStatus.NEW.code();
        } else {
            order.status = OrderStatus.PARTIALLY_FILLED.code();
        }
    }

    private long nextTradeId() {
        tradeSequence++;
        return ((long) (symbolId & 0xFFFF) << 48) | (tradeSequence & TRADE_ID_SEQUENCE_MASK);
    }

    private Order orderOf(long orderId) {
        int slot = index.get(orderId);
        return slot < 0 ? null : pool.get(slot);
    }

    public int symbolId() {
        return symbolId;
    }

    public int activeOrderCount() {
        return index.size();
    }

    public long tradeCount() {
        return tradeSequence;
    }

    public long bestBidPrice() {
        return book.bestBidPrice();
    }

    public long bestAskPrice() {
        return book.bestAskPrice();
    }

    public long bestBidQuantity() {
        return book.bestBidQuantity();
    }

    public long bestAskQuantity() {
        return book.bestAskQuantity();
    }

    public int bidLevelCount() {
        return book.bidLevelCount();
    }

    public int askLevelCount() {
        return book.askLevelCount();
    }

    public long bidPriceAt(int index) {
        return book.bidPriceAt(index);
    }

    public long bidQuantityAt(int index) {
        return book.bidQuantityAt(index);
    }

    public int bidOrderCountAt(int index) {
        return book.bidOrderCountAt(index);
    }

    public long askPriceAt(int index) {
        return book.askPriceAt(index);
    }

    public long askQuantityAt(int index) {
        return book.askQuantityAt(index);
    }

    public int askOrderCountAt(int index) {
        return book.askOrderCountAt(index);
    }
}