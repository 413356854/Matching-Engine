package com.exchange.order.entrust;

import com.exchange.common.history.TradeHistoryRecord;

/**
 * 撮合成交记录出口。每次成交由 update 线程调用一次，Order Slot 在当前批次结束时把记录
 * 按批发送到 {@code order-slot-N-trade-aeron}，由 history 服务消费后写入 QuestDB {@code mf_trade}。
 *
 * <p>实现方只做当前执行线程内的缓冲，不得阻塞或抛异常。</p>
 */
@FunctionalInterface
public interface TradeHistorySink {

    TradeHistorySink NOOP = record -> {
    };

    void onTradeHistory(TradeHistoryRecord record);
}
