package com.exchange.common.kline;

import static org.assertj.core.api.Assertions.assertThat;

import com.exchange.common.market.MarketDataTick;
import org.junit.jupiter.api.Test;

class KlineTest {

    private static final long BUCKET = 1_700_000_000_000_000L;

    private static MarketDataTick tick(
            int symbolId, long ts, long open, long high, long low, long close,
            long qty, long amount, int trades) {
        return new MarketDataTick(
                symbolId, ts, open, high, low, close, qty, amount, trades);
    }

    @Test
    void openedFromTickUsesTickOhlcAndTotals() {
        Kline kline = Kline.opened(
                tick(1, BUCKET, 100, 103, 98, 102, 15, 1510, 5),
                "BTCUSDT", KlineInterval.ONE_MINUTE, BUCKET, 0, 10L);

        assertThat(kline.symbolId()).isEqualTo(1);
        assertThat(kline.symbol()).isEqualTo("BTCUSDT");
        assertThat(kline.interval()).isEqualTo(KlineInterval.ONE_MINUTE);
        assertThat(kline.bucketStartMicros()).isEqualTo(BUCKET);
        assertThat(kline.openPrice()).isEqualTo(100L);
        assertThat(kline.highPrice()).isEqualTo(103L);
        assertThat(kline.lowPrice()).isEqualTo(98L);
        assertThat(kline.closePrice()).isEqualTo(102L);
        assertThat(kline.volume()).isEqualTo(15L);
        assertThat(kline.amount()).isEqualTo(1510L);
        assertThat(kline.tradeCount()).isEqualTo(5L);
        assertThat(kline.sourceSlot()).isZero();
        assertThat(kline.sourcePosition()).isEqualTo(10L);
    }

    @Test
    void openedWithPreviousCloseCoversOpenAndTickRange() {
        // 上一根 close=105，高于本条行情的 high=102：新线 high 至少为 open，low 取行情 low。
        Kline kline = Kline.opened(
                tick(1, BUCKET, 100, 102, 99, 101, 3, 303, 1),
                "BTCUSDT", KlineInterval.ONE_MINUTE, BUCKET, 105L, 1, 20L);

        assertThat(kline.openPrice()).isEqualTo(105L);
        assertThat(kline.highPrice()).isEqualTo(105L);
        assertThat(kline.lowPrice()).isEqualTo(99L);
        assertThat(kline.closePrice()).isEqualTo(101L);
    }

    @Test
    void updatedExtendsHighLowAndAccumulatesTotals() {
        Kline first = Kline.opened(
                tick(1, BUCKET, 100, 102, 99, 101, 4, 400, 2),
                "BTCUSDT", KlineInterval.ONE_MINUTE, BUCKET, 0, 1L);
        Kline updated = first.updated(
                tick(1, BUCKET + 10, 101, 104, 98, 103, 6, 610, 3), 0, 2L);

        assertThat(updated.openPrice()).isEqualTo(100L);
        assertThat(updated.highPrice()).isEqualTo(104L);
        assertThat(updated.lowPrice()).isEqualTo(98L);
        assertThat(updated.closePrice()).isEqualTo(103L);
        assertThat(updated.volume()).isEqualTo(10L);
        assertThat(updated.amount()).isEqualTo(1010L);
        assertThat(updated.tradeCount()).isEqualTo(5L);
        assertThat(updated.sourcePosition()).isEqualTo(2L);
    }

    @Test
    void flatBarKeepsPreviousCloseWithZeroVolume() {
        Kline flat = Kline.flat(
                2, "ETHUSDT", KlineInterval.FIVE_MINUTES, BUCKET, 2500L, 1, 7L);

        assertThat(flat.symbolId()).isEqualTo(2);
        assertThat(flat.openPrice()).isEqualTo(2500L);
        assertThat(flat.highPrice()).isEqualTo(2500L);
        assertThat(flat.lowPrice()).isEqualTo(2500L);
        assertThat(flat.closePrice()).isEqualTo(2500L);
        assertThat(flat.volume()).isZero();
        assertThat(flat.amount()).isZero();
        assertThat(flat.tradeCount()).isZero();
    }

    @Test
    void alreadyIncludesOnlyMatchesSameSlotAndOlderOrEqualPosition() {
        Kline kline = Kline.flat(
                1, "BTCUSDT", KlineInterval.ONE_MINUTE, BUCKET, 100L, 0, 100L);
        assertThat(kline.alreadyIncludes(0, 100L)).isTrue();
        assertThat(kline.alreadyIncludes(0, 99L)).isTrue();
        assertThat(kline.alreadyIncludes(0, 101L)).isFalse();
        assertThat(kline.alreadyIncludes(1, 100L)).isFalse();
    }
}
