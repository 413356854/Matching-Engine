package com.exchange.marketdata.kline;

import static org.assertj.core.api.Assertions.assertThat;

import com.exchange.common.kline.Kline;
import com.exchange.common.kline.KlineAnchor;
import com.exchange.common.kline.KlineInterval;
import java.util.List;
import org.junit.jupiter.api.Test;

class InMemoryKlineRepositoryTest {

    private static final KlineInterval M1 = KlineInterval.ONE_MINUTE;
    private static final KlineInterval M5 = KlineInterval.FIVE_MINUTES;

    private static Kline kline(int symbolId, KlineInterval interval, long bucket, long close) {
        return new Kline(
                symbolId, "BTCUSDT", interval, bucket,
                close, close, close, close, 1, close, 1, 0, bucket);
    }

    @Test
    void queriesReturnOrderedAndClampedResults() {
        InMemoryKlineRepository repository = new InMemoryKlineRepository();
        repository.insertKlines(List.of(
                kline(1, M1, 0L, 100L),
                kline(1, M1, 60_000_000L, 101L),
                kline(1, M1, 120_000_000L, 102L),
                kline(2, M1, 60_000_000L, 200L),
                kline(1, M5, 0L, 100L)));

        assertThat(repository.findKlines(1, M1, 2))
                .extracting(Kline::bucketStartMicros)
                .containsExactly(60_000_000L, 120_000_000L);
        assertThat(repository.findRecentKlines(null, null, 10))
                .extracting(Kline::bucketStartMicros)
                .containsExactly(120_000_000L, 60_000_000L, 60_000_000L, 0L, 0L);
        assertThat(repository.findRecentKlines(1, M1, 10))
                .extracting(Kline::bucketStartMicros)
                .containsExactly(120_000_000L, 60_000_000L, 0L);
        assertThat(repository.findKlinesBetween(1, M1, 30_000_000L, 90_000_000L))
                .extracting(Kline::bucketStartMicros)
                .containsExactly(60_000_000L);
        assertThat(repository.findLatestKline(1, M1).closePrice()).isEqualTo(102L);

        repository.upsertAnchors(List.of(new KlineAnchor(1, "BTCUSDT", M1, 120_000_000L)));
        assertThat(repository.findAnchor(1, M1).bucketStartMicros())
                .isEqualTo(120_000_000L);

        // 同一 bucket 后写覆盖。
        repository.insertKlines(List.of(kline(1, M1, 120_000_000L, 150L)));
        assertThat(repository.findKlines(1, M1, 3))
                .extracting(Kline::closePrice)
                .containsExactly(100L, 101L, 150L);

        assertThat(repository.truncateKlines()).isEqualTo(5L);
        assertThat(repository.findKlines(1, M1, 10)).isEmpty();
        assertThat(repository.findAnchor(1, M1)).isNull();
    }
}
