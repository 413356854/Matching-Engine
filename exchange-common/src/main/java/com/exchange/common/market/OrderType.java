package com.exchange.common.market;

/** Order type. Wire codes are shared with the SBE schema. */
public enum OrderType {
    /** 限价单：必须携带大于 0 的价格，未成交部分挂单。 */
    LIMIT((byte) 0),
    /** 市价单：价格固定为 0，按 IOC 处理不挂单；市价买入必须携带计价币预算 amount。 */
    MARKET((byte) 1);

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
            case 1 -> MARKET;
            default -> throw new IllegalArgumentException("unknown order type: " + code);
        };
    }
}
