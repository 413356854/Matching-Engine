package com.exchange.marketdata.kline;

import com.exchange.common.kline.KlineInterval;
import java.util.ArrayList;
import java.util.List;

/**
 * K 线聚合配置（对应 {@code config/marketdata.properties} 的 {@code marketdata.kline.*}）。
 *
 * @param intervals       需要聚合的周期，按配置顺序；基准周期优先 1m（缺省时取第一个）
 * @param flushIntervalMs 内存快照批量落库的间隔（毫秒），默认 1000
 */
public record KlineConfig(List<KlineInterval> intervals, long flushIntervalMs) {

    public static final String DEFAULT_INTERVALS = "1m";
    public static final long DEFAULT_FLUSH_INTERVAL_MS = 1_000L;

    public KlineConfig {
        if (intervals == null || intervals.isEmpty()) {
            throw new IllegalArgumentException("at least one kline interval is required");
        }
        intervals = List.copyOf(intervals);
        if (flushIntervalMs < 1L) {
            throw new IllegalArgumentException(
                    "marketdata.kline.flush-interval-ms must be >= 1: " + flushIntervalMs);
        }
    }

    /**
     * 解析逗号分隔的周期 label（大小写敏感：{@code 1m} 为分钟，{@code 1M} 为自然月）；
     * 未知周期在启动时直接失败，避免消费到第一条行情才发现配置错误。
     */
    public static KlineConfig parse(String intervalsRaw, long flushIntervalMs) {
        String raw = intervalsRaw == null || intervalsRaw.isBlank()
                ? DEFAULT_INTERVALS : intervalsRaw;
        List<KlineInterval> intervals = new ArrayList<>();
        for (String part : raw.split(",")) {
            String label = part.strip();
            if (label.isEmpty()) {
                continue;
            }
            KlineInterval interval = KlineInterval.of(label);
            if (!intervals.contains(interval)) {
                intervals.add(interval);
            }
        }
        return new KlineConfig(intervals, flushIntervalMs);
    }
}
