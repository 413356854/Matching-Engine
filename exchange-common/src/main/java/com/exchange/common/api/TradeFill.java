package com.exchange.common.api;

/** One fill produced for a submitted order (order service -> gateway/report). */
public record TradeFill(
        long tradeId,
        int symbolId,
        long price,
        long quantity,
        long takerOrderId,
        long makerOrderId,
        byte takerSide) {
}