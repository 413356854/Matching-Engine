package com.exchange.marketdata.stream;

import com.exchange.common.market.MarketDataTick;

/**
 * 消费行情队列后的处理回调。
 *
 * <p>行情队列上的每条消息对应 Order update 线程一个入站批次按交易对聚合出的
 * {@link MarketDataTick}；{@code position} 是该消息在共享行情流中的 Aeron 位置，
 * 由 K 线聚合用于幂等水位（重投 / 重启重放去重）。</p>
 */
@FunctionalInterface
public interface MarketDataTickHandler {

    /**
     * @param slot     Order Slot（产生该行情的 Slot）
     * @param position 该消息在行情流中的 Aeron 位置
     * @param tick     解码后的聚合行情
     */
    void onTick(int slot, long position, MarketDataTick tick);
}
