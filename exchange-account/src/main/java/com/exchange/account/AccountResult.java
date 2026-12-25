package com.exchange.account;

/**
 * Result codes for account operations (primitive to keep the account hot path allocation-free).
 *
 * <p>Freeze, release and settlement use only {@link #OK} or
 * {@link #INSUFFICIENT_FUNDS}. The remaining code exists only for rejecting a malformed
 * admin deposit command; it is never returned by freeze/release/settlement.</p>
 */
public final class AccountResult {

    public static final byte OK = 0;
    public static final byte INSUFFICIENT_FUNDS = 1;
    /** Malformed admin command (never returned by freeze/release/settlement). */
    public static final byte INVALID = 4;

    private AccountResult() {
    }
}
