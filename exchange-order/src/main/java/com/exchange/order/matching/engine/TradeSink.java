package com.exchange.order.matching.engine;

import com.exchange.common.context.OrderLaneContext;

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

    /** 按 lane 上下文回调成交；默认忽略上下文回到旧签名，兼容旧 TradeSink 实现。 */
    default void onTrade(
            OrderLaneContext context,
            long tradeId,
            int symbolId,
            long price,
            long quantity,
            long takerOrderId,
            long makerOrderId,
            byte takerSide) {
        onTrade(tradeId, symbolId, price, quantity, takerOrderId, makerOrderId, takerSide);
    }

    /**
     * 挂单在撮合过程中剩余量变成微尘（按数量基准 floor 成交金额为 0），已从订单簿移除。
     * 委托侧据此按终态收尾并退回未使用冻结；默认空实现保持旧调用方兼容。
     */
    default void onOrderClosed(long orderId) {
    }

    /** 按 lane 上下文回调微尘挂单关闭；默认忽略上下文回到旧签名。 */
    default void onOrderClosed(OrderLaneContext context, long orderId) {
        onOrderClosed(orderId);
    }
}
