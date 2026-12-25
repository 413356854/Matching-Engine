package com.exchange.websocket.service;

import static org.assertj.core.api.Assertions.assertThat;

import com.exchange.common.kline.KlineInterval;
import com.exchange.common.kline.KlineSnapshot;
import java.util.List;
import org.junit.jupiter.api.Test;

class KlineSnapshotCacheTest {

    private static final List<KlineInterval> INTERVALS =
            List.of(KlineInterval.ONE_MINUTE, KlineInterval.FIVE_MINUTES);

    private static KlineSnapshot snapshot(
            int symbolId, KlineInterval interval, long bucket, long close) {
        return new KlineSnapshot(
                symbolId, interval, bucket, 100L, close, 99L, close, 1L, close, 1L);
    }

    @Test
    void keepsLatestSnapshotPerIntervalAndIgnoresOlderOrUnknownIntervals() {
        KlineSnapshotCache cache = new KlineSnapshotCache(INTERVALS);
        KlineSnapshot minute = snapshot(1, KlineInterval.ONE_MINUTE, 60_000_000L, 101L);
        cache.update(minute);
        cache.update(snapshot(1, KlineInterval.FIVE_MINUTES, 300_000_000L, 105L));
        cache.update(snapshot(2, KlineInterval.ONE_MINUTE, 60_000_000L, 51L));
        // 同一 bucket 的后续更新覆盖；更早 bucket 的迟到快照忽略；未配置周期忽略。
        KlineSnapshot updated = snapshot(1, KlineInterval.ONE_MINUTE, 60_000_000L, 102L);
        cache.update(updated);
        cache.update(snapshot(1, KlineInterval.ONE_MINUTE, 1L, 1L));
        cache.update(snapshot(1, KlineInterval.ONE_DAY, 86_400_000_000L, 999L));

        List<KlineSnapshot> latest = cache.latest(1);
        assertThat(latest).containsExactly(
                updated,
                snapshot(1, KlineInterval.FIVE_MINUTES, 300_000_000L, 105L));
        assertThat(cache.latest(2)).extracting(KlineSnapshot::closePrice)
                .containsExactly(51L);
        assertThat(cache.latest(9)).isEmpty();
        assertThat(cache.size()).isEqualTo(3);
    }

    @Test
    void replacesSnapshotWhenNewerBucketArrives() {
        KlineSnapshotCache cache = new KlineSnapshotCache(INTERVALS);
        cache.update(snapshot(1, KlineInterval.ONE_MINUTE, 60_000_000L, 101L));
        KlineSnapshot next = snapshot(1, KlineInterval.ONE_MINUTE, 120_000_000L, 103L);
        cache.update(next);
        cache.update(snapshot(1, KlineInterval.ONE_MINUTE, 60_000_000L, 50L));

        assertThat(cache.latest(1)).containsExactly(next);
    }
}
