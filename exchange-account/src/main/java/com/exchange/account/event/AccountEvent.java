package com.exchange.account.event;

/** Pre-allocated Disruptor event for account operations. */
public final class AccountEvent {

    public static final byte FREEZE = 1;
    public static final byte RELEASE = 2;
    public static final byte SETTLE_LEG = 3;

    public byte eventType;
    public long accountId;
    public long orderId;
    public long freezeId;
    public long tradeId;
    public byte legType;
    public int assetId;
    public long amount;

    public void reset() {
        eventType = 0;
        accountId = 0L;
        orderId = 0L;
        freezeId = 0L;
        tradeId = 0L;
        legType = 0;
        assetId = 0;
        amount = 0L;
    }
}