package com.exchange.account;

/** Result codes for account operations (primitive to keep account hot path allocation-free). */
public final class AccountResult {

    public static final byte OK = 0;
    public static final byte INSUFFICIENT_FUNDS = 1;
    public static final byte UNKNOWN_ORDER = 2;
    /** Duplicate operation detected; state unchanged (idempotent success semantically). */
    public static final byte DUPLICATE = 3;
    public static final byte INVALID = 4;
    public static final byte INSUFFICIENT_FROZEN = 5;
    public static final byte CAPACITY = 6;

    private AccountResult() {
    }
}