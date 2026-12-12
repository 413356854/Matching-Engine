package com.exchange.order.event;

/** Pre-allocated Disruptor event for the order module. */
public final class OrderEvent {

    public byte eventType;
    public long orderId;
    public long accountId;
    public long price;
    public long quantity;
    public int symbolId;
    public byte side;

    public void reset() {
        eventType = 0;
        orderId = 0L;
        accountId = 0L;
        price = 0L;
        quantity = 0L;
        symbolId = 0;
        side = 0;
    }
}