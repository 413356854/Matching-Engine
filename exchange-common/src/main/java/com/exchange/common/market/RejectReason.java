package com.exchange.common.market;

/** Business reject reasons (wire codes shared with SBE schema). */
public enum RejectReason {
    NONE((byte) 0),
    INVALID_ORDER((byte) 1),
    UNKNOWN_ORDER((byte) 2),
    INSUFFICIENT_FUNDS((byte) 3),
    QUEUE_FULL((byte) 4),
    DUPLICATE_ORDER((byte) 5),
    ACCOUNT_MISMATCH((byte) 6);

    private final byte code;

    RejectReason(byte code) {
        this.code = code;
    }

    public byte code() {
        return code;
    }

    public static RejectReason of(byte code) {
        for (RejectReason reason : values()) {
            if (reason.code == code) {
                return reason;
            }
        }
        throw new IllegalArgumentException("unknown reject reason: " + code);
    }
}