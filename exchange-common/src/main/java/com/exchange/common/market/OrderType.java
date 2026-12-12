package com.exchange.common.market;

/** Order type (MVP: LIMIT only). */
public enum OrderType {
    LIMIT((byte) 0);

    private final byte code;

    OrderType(byte code) {
        this.code = code;
    }

    public byte code() {
        return code;
    }

    public static OrderType of(byte code) {
        return switch (code) {
            case 0 -> LIMIT;
            default -> throw new IllegalArgumentException("unknown order type: " + code);
        };
    }
}