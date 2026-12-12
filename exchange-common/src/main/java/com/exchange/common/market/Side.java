package com.exchange.common.market;

/** Order side. Wire codes are shared with the SBE schema. */
public enum Side {
    BUY((byte) 0),
    SELL((byte) 1);

    private final byte code;

    Side(byte code) {
        this.code = code;
    }

    public byte code() {
        return code;
    }

    public Side opposite() {
        return this == BUY ? SELL : BUY;
    }

    public static Side of(byte code) {
        return switch (code) {
            case 0 -> BUY;
            case 1 -> SELL;
            default -> throw new IllegalArgumentException("unknown side code: " + code);
        };
    }
}