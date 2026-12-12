package com.exchange.order.matching.orderbook;

/** Pre-allocated price level with a FIFO linked list of order slots. */
public final class PriceLevel {

    public long price;
    public long totalQuantity;
    public int headOrderSlot = -1;
    public int tailOrderSlot = -1;
    public int orderCount;

    public void reset(long price) {
        this.price = price;
        this.totalQuantity = 0L;
        this.headOrderSlot = -1;
        this.tailOrderSlot = -1;
        this.orderCount = 0;
    }
}