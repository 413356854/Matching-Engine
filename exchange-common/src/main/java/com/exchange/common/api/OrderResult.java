package com.exchange.common.api;

import java.util.List;

/** Result/aggregate report of a submit/cancel operation. */
public record OrderResult(
        boolean accepted,
        byte reason,
        long orderId,
        long accountId,
        int symbolId,
        byte side,
        long price,
        long quantity,
        long filledQuantity,
        long remainingQuantity,
        byte status,
        List<TradeFill> trades) {

    public OrderResult {
        trades = List.copyOf(trades);
    }

    public static OrderResult rejected(long orderId, long accountId, int symbolId, byte reason) {
        return new OrderResult(
                false, reason, orderId, accountId, symbolId, (byte) 0, 0L, 0L, 0L, 0L, (byte) 4, List.of());
    }
}