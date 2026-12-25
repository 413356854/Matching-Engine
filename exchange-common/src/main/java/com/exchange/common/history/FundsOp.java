package com.exchange.common.history;

/** 资金流水变动类型（写入 QuestDB {@code mf_funds_flow.op} 列）。 */
public final class FundsOp {

    public static final byte DEPOSIT = 1;
    public static final byte FREEZE = 2;
    public static final byte RELEASE = 3;
    public static final byte SETTLE = 4;

    private FundsOp() {
    }

    public static String name(byte op) {
        return switch (op) {
            case DEPOSIT -> "DEPOSIT";
            case FREEZE -> "FREEZE";
            case RELEASE -> "RELEASE";
            case SETTLE -> "SETTLE";
            default -> "UNKNOWN";
        };
    }
}
