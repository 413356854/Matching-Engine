package com.exchange.common.market;

/** Order lifecycle status. */
public enum OrderStatus {
    NEW((byte) 0),
    PARTIALLY_FILLED((byte) 1),
    FILLED((byte) 2),
    CANCELED((byte) 3),
    REJECTED((byte) 4);

    private final byte code;

    OrderStatus(byte code) {
        this.code = code;
    }

    public byte code() {
        return code;
    }

    public static OrderStatus of(byte code) {
        return switch (code) {
            case 0 -> NEW;
            case 1 -> PARTIALLY_FILLED;
            case 2 -> FILLED;
            case 3 -> CANCELED;
            case 4 -> REJECTED;
            default -> throw new IllegalArgumentException("unknown order status: " + code);
        };
    }
}