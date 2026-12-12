package com.exchange.order.matching.engine;

/** Callback for generated trades. Implementations must not allocate in the hot path. */
@FunctionalInterface
public interface TradeSink {

    void onTrade(
            long tradeId,
            int symbolId,
            long price,
            long quantity,
            long takerOrderId,
            long makerOrderId,
            byte takerSide);
}