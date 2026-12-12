package com.exchange.account.settlement;

/** Settlement leg types for one trade (each account contributes two legs). */
public final class LegType {

    public static final byte BUY_BASE_CREDIT = 0;
    public static final byte BUY_QUOTE_DEBIT = 1;
    public static final byte SELL_BASE_DEBIT = 2;
    public static final byte SELL_QUOTE_CREDIT = 3;

    private LegType() {
    }

    public static boolean isValid(byte legType) {
        return legType >= 0 && legType <= 3;
    }
}