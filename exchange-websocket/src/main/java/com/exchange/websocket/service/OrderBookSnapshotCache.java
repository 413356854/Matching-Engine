package com.exchange.websocket.service;

import com.exchange.common.market.OrderBookSnapshot;
import java.util.List;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;

/**
 * 每个交易对最新一份盘口快照的内存缓存。
 *
 * <p>只有消费线程（{@link OrderBookSnapshotConsumer}）写入；推送线程与订阅回执读取。
 * 写入的是完整的不可变 {@link OrderBookSnapshot}，读取无需加锁。</p>
 */
public final class OrderBookSnapshotCache {

    private final ConcurrentMap<Integer, OrderBookSnapshot> snapshots = new ConcurrentHashMap<>();

    /** 用队列收到的最新快照覆盖该交易对缓存。 */
    public void update(OrderBookSnapshot snapshot) {
        if (snapshot == null) {
            return;
        }
        snapshots.put(snapshot.symbolId(), snapshot);
    }

    /** 返回交易对最新快照；尚未收到任何盘口消息时返回 {@code null}。 */
    public OrderBookSnapshot get(int symbolId) {
        return snapshots.get(symbolId);
    }

    /** 返回交易对最新快照；尚未收到时返回双边均为空的占位快照。 */
    public OrderBookSnapshot getOrEmpty(int symbolId, long nowMicros) {
        OrderBookSnapshot snapshot = snapshots.get(symbolId);
        return snapshot != null
                ? snapshot
                : new OrderBookSnapshot(symbolId, 0L, nowMicros, List.of(), List.of());
    }

    /** 已有缓存快照的交易对数量（观测用）。 */
    public int size() {
        return snapshots.size();
    }

    public void clear() {
        snapshots.clear();
    }
}
