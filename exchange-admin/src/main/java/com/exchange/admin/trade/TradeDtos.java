package com.exchange.admin.trade;

/** 交易页兼容层请求/响应 DTO（字段命名与源前端 api.ts 对齐）。 */
public final class TradeDtos {

    private TradeDtos() {
    }

    public record PlaceOrderRequest(
            String requestId,
            Long userId,
            String symbol,
            String side,
            String type,
            Long price,
            Long quantity,
            Long amount) {
    }

    public record PlaceOrderResponse(
            boolean success,
            String reason,
            String requestId,
            Long orderId,
            String symbol) {
    }

    public record CancelOrderRequest(
            String requestId,
            Long userId,
            String symbol,
            Long orderId) {
    }

    public record CancelOrderResponse(
            boolean success,
            String reason,
            String requestId,
            Long orderId,
            String symbol) {
    }

    public record RechargeRequest(
            Long userId,
            String currency,
            Long amount) {
    }

    public record RechargeResponse(
            boolean success,
            String reason,
            String requestId,
            Long userId,
            String currency,
            Long amount,
            Long displayAmount,
            Integer scale) {
    }
}
