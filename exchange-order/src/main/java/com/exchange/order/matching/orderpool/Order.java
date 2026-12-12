package com.exchange.order.matching.orderpool;

import com.exchange.common.market.OrderStatus;
import com.exchange.common.market.Side;

/**
 * Pre-allocated, mutable order. Instances are owned by {@link OrderPool} and are never
 * created on the matching hot path.
 */
public final class Order {

    public long orderId;
    public long accountId;
    public long price;
    public long quantity;
    public long filledQuantity;
    public int symbolId;
    /** {@link Side#code()}. */
    public byte side;
    /** {@link OrderStatus#code()}. */
    public byte status;
    /** Slot in the owning pool. */
    public int slot = -1;
    /** Price-level slot in the order book (stable while the order is resting). */
    public int levelSlot = -1;
    /** Previous order slot in the price-level FIFO. */
    public int prevSlot = -1;
    /** Next order slot in the price-level FIFO. */
    public int nextSlot = -1;
    /** Monotonic time priority within the engine. */
    public long sequence;

    public long remainingQuantity() {
        return quantity - filledQuantity;
    }

    public boolean isFilled() {
        return filledQuantity >= quantity;
    }

    public void reset() {
        orderId = 0L;
        accountId = 0L;
        price = 0L;
        quantity = 0L;
        filledQuantity = 0L;
        symbolId = 0;
        side = 0;
        status = OrderStatus.NEW.code();
        slot = -1;
        levelSlot = -1;
        prevSlot = -1;
        nextSlot = -1;
        sequence = 0L;
    }
}