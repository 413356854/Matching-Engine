package com.exchange.common.api;

/** Cross-module limit-order request (gateway -> order service). */
public record OrderRequest(
        long orderId,
        long accountId,
        int symbolId,
        byte side,
        byte orderType,
        long price,
        long quantity,
        String clientOrderId,
        long timestamp) {
}