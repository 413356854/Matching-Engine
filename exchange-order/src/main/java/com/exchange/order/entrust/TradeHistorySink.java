package com.exchange.order.entrust;

import com.exchange.common.context.OrderLaneContext;

/**
 * 撮合成交记录出口。每次成交由 update 线程调用一次，Order Slot 在当前批次结束时把记录
 * 按批发送到 {@code order-slot-N-trade-aeron}，由 history 服务消费后写入 QuestDB {@code mf_trade}。
 *
 * <p>实现方只做当前执行线程内的缓冲，不得阻塞或抛异常。记录实例由实现方自行获取
 * （Aeron 出口从本 lane 的对象池复用并原地写入），调用方只传原始字段、不构造记录对象；
 * 无历史出口时 {@link #NOOP} 不产生任何分配。</p>
 */
@FunctionalInterface
public interface TradeHistorySink {

    TradeHistorySink NOOP = (context, tradeId, symbolId, price, quantity, amount,
                             takerOrderId, makerOrderId, takerSide, executedAtMicros) -> {
    };

    void onTradeHistory(
            OrderLaneContext context,
            long tradeId,
            int symbolId,
            long price,
            long quantity,
            long amount,
            long takerOrderId,
            long makerOrderId,
            byte takerSide,
            long executedAtMicros);
}
