package com.exchange.marketdata.kline;

import com.exchange.common.kline.Kline;

/**
 * K 线更新回调：每次行情聚合使内存 K 线快照发生变化后回调（在行情消费线程同步调用）。
 *
 * <p>实现必须快速且不抛异常——通常用于把最新 K 线非阻塞地广播给 websocket 模块。
 * 默认实现为空操作。</p>
 */
@FunctionalInterface
public interface KlineUpdateHandler {

    KlineUpdateHandler NOOP = kline -> { };

    /** 一条内存 K 线快照发生变化（新建、更新或补线）。 */
    void onKline(Kline kline);
}
