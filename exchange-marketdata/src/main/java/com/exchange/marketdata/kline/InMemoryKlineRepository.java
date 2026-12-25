package com.exchange.marketdata.kline;

import com.exchange.common.kline.Kline;
import com.exchange.common.kline.KlineAnchor;
import com.exchange.common.kline.KlineInterval;
import com.exchange.common.kline.KlineRepository;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * 内存版 {@link KlineRepository}：语义与 QuestDB 实现一致（同一 bucket 后写覆盖、
 * 锚点按 (symbolId, interval) 覆盖、清空同时清掉 K 线与锚点）。
 *
 * <p>用途：单元测试、以及 {@code marketdata.kline.questdb.enabled=false}（或 QuestDB
 * 未启用）时的降级模式 —— 此时 K 线仍能聚合、查询，但进程重启后不保留。</p>
 */
public final class InMemoryKlineRepository implements KlineRepository {

    private static final int MAX_LIMIT = 1_000;

    private final Map<BucketKey, Kline> klines = new ConcurrentHashMap<>();
    private final Map<SymbolIntervalKey, KlineAnchor> anchors = new ConcurrentHashMap<>();

    @Override
    public synchronized KlineAnchor findAnchor(int symbolId, KlineInterval interval) {
        return anchors.get(new SymbolIntervalKey(symbolId, interval));
    }

    @Override
    public synchronized Kline findLatestKline(int symbolId, KlineInterval interval) {
        Kline latest = null;
        for (Kline kline : klines.values()) {
            if (kline.symbolId() != symbolId || kline.interval() != interval) {
                continue;
            }
            if (latest == null || kline.bucketStartMicros() > latest.bucketStartMicros()) {
                latest = kline;
            }
        }
        return latest;
    }

    @Override
    public synchronized List<Kline> findKlinesBetween(
            int symbolId, KlineInterval interval, long fromMicros, long toMicros) {
        List<Kline> rows = new ArrayList<>();
        for (Kline kline : klines.values()) {
            if (kline.symbolId() == symbolId
                    && kline.interval() == interval
                    && kline.bucketStartMicros() >= fromMicros
                    && kline.bucketStartMicros() <= toMicros) {
                rows.add(kline);
            }
        }
        rows.sort(Comparator.comparingLong(Kline::bucketStartMicros));
        return List.copyOf(rows);
    }

    @Override
    public synchronized List<Kline> findKlines(int symbolId, KlineInterval interval, int limit) {
        int safeLimit = clamp(limit);
        List<Kline> rows = new ArrayList<>();
        for (Kline kline : klines.values()) {
            if (kline.symbolId() == symbolId && kline.interval() == interval) {
                rows.add(kline);
            }
        }
        rows.sort(Comparator.comparingLong(Kline::bucketStartMicros).reversed());
        if (rows.size() > safeLimit) {
            rows = new ArrayList<>(rows.subList(0, safeLimit));
        }
        rows.sort(Comparator.comparingLong(Kline::bucketStartMicros));
        return List.copyOf(rows);
    }

    @Override
    public synchronized List<Kline> findRecentKlines(
            Integer symbolId, KlineInterval interval, int limit) {
        int safeLimit = clamp(limit);
        List<Kline> rows = new ArrayList<>();
        for (Kline kline : klines.values()) {
            if (symbolId != null && kline.symbolId() != symbolId) {
                continue;
            }
            if (interval != null && kline.interval() != interval) {
                continue;
            }
            rows.add(kline);
        }
        rows.sort(Comparator.comparingLong(Kline::bucketStartMicros).reversed());
        if (rows.size() > safeLimit) {
            rows = rows.subList(0, safeLimit);
        }
        return List.copyOf(rows);
    }

    @Override
    public synchronized void insertKlines(List<Kline> batch) {
        if (batch == null) {
            return;
        }
        for (Kline kline : batch) {
            if (kline == null) {
                throw new IllegalArgumentException("kline must not be null");
            }
            klines.put(
                    new BucketKey(kline.symbolId(), kline.interval(), kline.bucketStartMicros()),
                    kline);
        }
    }

    @Override
    public synchronized void upsertAnchors(List<KlineAnchor> batch) {
        if (batch == null) {
            return;
        }
        for (KlineAnchor anchor : batch) {
            if (anchor == null) {
                throw new IllegalArgumentException("kline anchor must not be null");
            }
            anchors.put(
                    new SymbolIntervalKey(anchor.symbolId(), anchor.interval()), anchor);
        }
    }

    @Override
    public synchronized long truncateKlines() {
        long count = klines.size();
        klines.clear();
        anchors.clear();
        return count;
    }

    private static int clamp(int limit) {
        return Math.max(1, Math.min(limit, MAX_LIMIT));
    }

    private record BucketKey(int symbolId, KlineInterval interval, long bucketStartMicros) {
    }

    private record SymbolIntervalKey(int symbolId, KlineInterval interval) {
    }
}
