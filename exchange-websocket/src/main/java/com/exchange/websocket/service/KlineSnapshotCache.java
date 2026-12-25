package com.exchange.websocket.service;

import com.exchange.common.kline.KlineInterval;
import com.exchange.common.kline.KlineSnapshot;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;

/**
 * 每个交易对各配置周期的最新 K 线快照缓存（websocket 侧）。
 *
 * <p>只有消费线程（{@link KlineSnapshotConsumer}）写入：marketdata 模块每产生一笔 K 线变化
 * 就以 {@code KlineSnapshotCodec} 发到 {@code kline-aeron}，这里按
 * {@code (symbolId, interval)} 覆盖保存；同一周期收到更早 bucket 的迟到快照时忽略，
 * 同一 bucket 的后续快照（成交量 / 收盘价更新）覆盖。推送线程按配置周期顺序读取，
 * 未知周期直接忽略。</p>
 */
public final class KlineSnapshotCache {

    private final List<KlineInterval> intervals;
    private final ConcurrentMap<SymbolIntervalKey, KlineSnapshot> snapshots =
            new ConcurrentHashMap<>();

    public KlineSnapshotCache(List<KlineInterval> intervals) {
        if (intervals == null || intervals.isEmpty()) {
            throw new IllegalArgumentException("at least one kline interval is required");
        }
        this.intervals = List.copyOf(intervals);
    }

    /** 用队列收到的最新 K 线快照更新缓存。 */
    public void update(KlineSnapshot snapshot) {
        if (snapshot == null || !intervals.contains(snapshot.interval())) {
            return;
        }
        SymbolIntervalKey key = new SymbolIntervalKey(snapshot.symbolId(), snapshot.interval());
        snapshots.compute(key, (ignored, current) -> {
            if (current == null) {
                return snapshot;
            }
            if (snapshot.bucketStartMicros() < current.bucketStartMicros()) {
                // 更早 bucket 的迟到快照不覆盖当前柱。
                return current;
            }
            return snapshot;
        });
    }

    /** 返回交易对各配置周期当前最新 K 线（按配置周期顺序）；尚未收到的周期不返回。 */
    public List<KlineSnapshot> latest(int symbolId) {
        List<KlineSnapshot> result = new ArrayList<>(intervals.size());
        for (KlineInterval interval : intervals) {
            KlineSnapshot snapshot = snapshots.get(new SymbolIntervalKey(symbolId, interval));
            if (snapshot != null) {
                result.add(snapshot);
            }
        }
        return List.copyOf(result);
    }

    /** 已缓存快照数量（观测 / 测试用）。 */
    public int size() {
        return snapshots.size();
    }

    public void clear() {
        snapshots.clear();
    }

    private record SymbolIntervalKey(int symbolId, KlineInterval interval) {
    }
}
