package com.exchange.account.freeze;

/** Pre-allocated record of one order's frozen funds. */
public final class FreezeRecord {

    public long orderId;
    public long freezeId;
    public int assetId;
    public long frozenAmount;
    public long remainingFrozen;
    public boolean active;

    public void reset() {
        orderId = 0L;
        freezeId = 0L;
        assetId = -1;
        frozenAmount = 0L;
        remainingFrozen = 0L;
        active = false;
    }
}