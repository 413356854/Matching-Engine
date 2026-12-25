package com.exchange.account.event;

/**
 * Pre-allocated Disruptor event for account operations. {@code orderId}/{@code tradeId} are only
 * correlation references for the funds-flow history; they are not stored as account state.
 */
public final class AccountEvent {

    public static final byte FREEZE = 1;
    public static final byte RELEASE = 2;
    public static final byte SETTLE = 3;

    public byte eventType;
    public long userId;
    public long orderId;
    public long tradeId;
    public int accountId;
    public long amount;
    public int creditAccountId;
    public long creditAmount;

    public void reset() {
        eventType = 0;
        userId = 0L;
        orderId = 0L;
        tradeId = 0L;
        accountId = 0;
        amount = 0L;
        creditAccountId = 0;
        creditAmount = 0L;
    }
}
