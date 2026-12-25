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

    /**
     * 挂单在撮合过程中剩余量变成微尘（按数量基准 floor 成交金额为 0），已从订单簿移除。
     * 委托侧据此按终态收尾并退回未使用冻结；默认空实现保持旧调用方兼容。
     */
    default void onOrderClosed(long orderId) {
    }
}
