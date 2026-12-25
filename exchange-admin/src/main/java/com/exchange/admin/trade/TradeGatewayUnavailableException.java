package com.exchange.admin.trade;

/** Gateway TCP 不可达 / 超时 / 协议异常，由 ApiExceptionHandler 映射为 503。 */
public class TradeGatewayUnavailableException extends RuntimeException {

    private final String reason;

    public TradeGatewayUnavailableException(String reason, String message, Throwable cause) {
        super(message, cause);
        this.reason = reason;
    }

    public TradeGatewayUnavailableException(String reason, String message) {
        this(reason, message, null);
    }

    public String reason() {
        return reason;
    }
}
