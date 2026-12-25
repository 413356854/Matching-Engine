package com.exchange.marketdata.kline;

import static org.assertj.core.api.Assertions.assertThat;

import com.exchange.common.kline.Kline;
import com.exchange.common.kline.KlineInterval;
import com.exchange.common.market.MarketDataTick;
import java.util.List;
import org.junit.jupiter.api.Test;

class KlineAggregatorTest {

    private static final KlineInterval MINUTE = KlineInterval.ONE_MINUTE;
    private static final KlineInterval FIVE_MINUTES = KlineInterval.FIVE_MINUTES;

    private static MarketDataTick tick(
            int symbolId, long ts, long open, long high, long low, long close,
            long qty, long amount, int trades) {
        return new MarketDataTick(
                symbolId, ts, open, high, low, close, qty, amount, trades);
    }

    @Test
    void opensUpdatesAndContinuesFromPreviousClose() {
        KlineAggregator aggregator = new KlineAggregator(List.of(MINUTE, FIVE_MINUTES));
        long minute0 = MINUTE.bucketStart(1_000_000_000L);

        Kline first = aggregator.next(
                null, tick(1, 1_000_000_000L, 100, 102, 99, 101, 4, 400, 2),
                "BTCUSDT", MINUTE, minute0, 0, 10L);
        assertThat(first.openPrice()).isEqualTo(100L);
        assertThat(first.highPrice()).isEqualTo(102L);
        assertThat(first.lowPrice()).isEqualTo(99L);
        assertThat(first.closePrice()).isEqualTo(101L);
        assertThat(first.volume()).isEqualTo(4L);
        assertThat(first.amount()).isEqualTo(400L);
        assertThat(first.tradeCount()).isEqualTo(2L);

        Kline updated = aggregator.next(
                first, tick(1, 1_000_000_000L + 5, 101, 104, 100, 103, 6, 610, 3),
                "BTCUSDT", MINUTE, minute0, 0, 11L);
        assertThat(updated.openPrice()).isEqualTo(100L);
        assertThat(updated.highPrice()).isEqualTo(104L);
        assertThat(updated.lowPrice()).isEqualTo(99L);
        assertThat(updated.closePrice()).isEqualTo(103L);
        assertThat(updated.volume()).isEqualTo(10L);
        assertThat(updated.amount()).isEqualTo(1010L);
        assertThat(updated.tradeCount()).isEqualTo(5L);
        assertThat(updated.sourcePosition()).isEqualTo(11L);

        long nextBucket = MINUTE.nextBucket(minute0);
        Kline continued = aggregator.next(
                updated, tick(1, nextBucket + 1, 90, 95, 88, 94, 1, 94, 1),
                "BTCUSDT", MINUTE, nextBucket, 0, 12L);
        assertThat(continued.bucketStartMicros()).isEqualTo(nextBucket);
        assertThat(continued.openPrice()).isEqualTo(103L);
        assertThat(continued.highPrice()).isEqualTo(103L);
        assertThat(continued.lowPrice()).isEqualTo(88L);
        assertThat(continued.closePrice()).isEqualTo(94L);
    }

    @Test
    void lateTickEarlierThanCurrentBucketReturnsNull() {
        KlineAggregator aggregator = new KlineAggregator(List.of(MINUTE));
        long minute0 = MINUTE.bucketStart(60_000_000L);
        long minute1 = MINUTE.nextBucket(minute0);
        Kline current = Kline.flat(1, "BTCUSDT", MINUTE, minute1, 100L, 0, 1L);

        assertThat(aggregator.next(
                current, tick(1, minute0, 100, 100, 100, 100, 1, 100, 1),
                "BTCUSDT", MINUTE, minute0, 0, 2L)).isNull();
    }

    @Test
    void mergeBaseBarHandlesNewSameAndLateBuckets() {
        KlineAggregator aggregator = new KlineAggregator(List.of(MINUTE, FIVE_MINUTES));
        long fiveStart = FIVE_MINUTES.bucketStart(600_000_000L);
        Kline base = Kline.opened(
                tick(1, 600_000_000L, 100, 105, 98, 104, 7, 700, 3),
                "BTCUSDT", MINUTE, 600_000_000L, 0, 5L);

        Kline created = aggregator.mergeBaseBar(null, base, FIVE_MINUTES, fiveStart, 0, 5L);
        assertThat(created.interval()).isEqualTo(FIVE_MINUTES);
        assertThat(created.bucketStartMicros()).isEqualTo(fiveStart);
        assertThat(created.openPrice()).isEqualTo(100L);
        assertThat(created.closePrice()).isEqualTo(104L);
        assertThat(created.volume()).isEqualTo(7L);

        // 同 bucket 合并：高低价扩展、量额笔数累加、close 取基准线 close。
        Kline base2 = new Kline(
                1, "BTCUSDT", MINUTE, 600_000_000L + 60_000_000L,
                104, 110, 95, 108, 3, 320, 1, 0, 6L);
        Kline merged = aggregator.mergeBaseBar(created, base2, FIVE_MINUTES, fiveStart, 0, 6L);
        assertThat(merged.openPrice()).isEqualTo(100L);
        assertThat(merged.highPrice()).isEqualTo(110L);
        assertThat(merged.lowPrice()).isEqualTo(95L);
        assertThat(merged.closePrice()).isEqualTo(108L);
        assertThat(merged.volume()).isEqualTo(10L);
        assertThat(merged.amount()).isEqualTo(1020L);
        assertThat(merged.tradeCount()).isEqualTo(4L);
        assertThat(merged.sourcePosition()).isEqualTo(6L);

        // 新 bucket：open 取上一根的 close，high/low 覆盖 open 与基准线范围。
        long nextFive = FIVE_MINUTES.nextBucket(fiveStart);
        Kline base3 = new Kline(
                1, "BTCUSDT", MINUTE, nextFive,
                107, 112, 106, 109, 2, 218, 1, 0, 7L);
        Kline next = aggregator.mergeBaseBar(merged, base3, FIVE_MINUTES, nextFive, 0, 7L);
        assertThat(next.bucketStartMicros()).isEqualTo(nextFive);
        assertThat(next.openPrice()).isEqualTo(108L);
        assertThat(next.highPrice()).isEqualTo(112L);
        assertThat(next.lowPrice()).isEqualTo(106L);
        assertThat(next.closePrice()).isEqualTo(109L);
        assertThat(next.volume()).isEqualTo(2L);

        // 晚于目标 bucket 的基准线（迟到）返回 null。
        assertThat(aggregator.mergeBaseBar(
                next, base, FIVE_MINUTES, fiveStart, 0, 8L)).isNull();
    }

    @Test
    void flatsUntilFillsEmptyBucketsWithPreviousClose() {
        KlineAggregator aggregator = new KlineAggregator(List.of(MINUTE, FIVE_MINUTES));
        long minute0 = MINUTE.bucketStart(0L);
        long minute3 = minute0 + 3L * 60_000_000L;
        Kline current = Kline.flat(1, "BTCUSDT", MINUTE, minute0, 123L, 0, 1L);

        List<Kline> flats = aggregator.flatsUntil(current, MINUTE, minute3, 0, 2L);
        assertThat(flats).hasSize(2);
        assertThat(flats.get(0).bucketStartMicros()).isEqualTo(minute0 + 60_000_000L);
        assertThat(flats.get(1).bucketStartMicros()).isEqualTo(minute0 + 2 * 60_000_000L);
        assertThat(flats).allSatisfy(flat -> {
            assertThat(flat.openPrice()).isEqualTo(123L);
            assertThat(flat.highPrice()).isEqualTo(123L);
            assertThat(flat.lowPrice()).isEqualTo(123L);
            assertThat(flat.closePrice()).isEqualTo(123L);
            assertThat(flat.volume()).isZero();
            assertThat(flat.tradeCount()).isZero();
            assertThat(flat.sourcePosition()).isEqualTo(2L);
        });
        assertThat(aggregator.flatsUntil(
                Kline.flat(1, "BTCUSDT", MINUTE, minute3, 123L, 0, 3L),
                MINUTE, minute3, 0, 4L)).isEmpty();
        assertThat(aggregator.flatsUntil(null, MINUTE, minute3, 0, 4L)).isEmpty();
    }

    @Test
    void commitAndClearMaintainCurrentState() {
        KlineAggregator aggregator = new KlineAggregator(List.of(MINUTE));
        Kline kline = Kline.flat(1, "BTCUSDT", MINUTE, 0L, 100L, 0, 1L);
        aggregator.commit(kline);
        assertThat(aggregator.current(1, MINUTE)).isEqualTo(kline);
        aggregator.clear();
        assertThat(aggregator.current(1, MINUTE)).isNull();
    }
}
