package com.exchange.common.kline;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.time.Instant;
import org.junit.jupiter.api.Test;

class KlineIntervalTest {

    private static long micros(String iso) {
        return KlineInterval.toMicros(Instant.parse(iso));
    }

    @Test
    void parsesLabelsCaseSensitively() {
        assertThat(KlineInterval.of("1m")).isEqualTo(KlineInterval.ONE_MINUTE);
        assertThat(KlineInterval.of("1M")).isEqualTo(KlineInterval.ONE_MONTH);
        assertThat(KlineInterval.of("12h")).isEqualTo(KlineInterval.TWELVE_HOURS);
        assertThat(KlineInterval.of("1d")).isEqualTo(KlineInterval.ONE_DAY);
        assertThat(KlineInterval.of(" 5m ")).isEqualTo(KlineInterval.FIVE_MINUTES);
        assertThatThrownBy(() -> KlineInterval.of("2m"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("unsupported kline interval");
        assertThatThrownBy(() -> KlineInterval.of("1H"))
                .isInstanceOf(IllegalArgumentException.class);
        assertThat(KlineInterval.supportedLabels())
                .isEqualTo("1m,5m,15m,30m,1h,4h,12h,1d,1M");
    }

    @Test
    void alignsFixedIntervalsByUtcEpochFloor() {
        long time = micros("2026-12-21T10:00:37.123456Z");
        assertThat(KlineInterval.ONE_MINUTE.bucketStart(time))
                .isEqualTo(micros("2026-12-21T10:00:00Z"));
        assertThat(KlineInterval.FIVE_MINUTES.bucketStart(time))
                .isEqualTo(micros("2026-12-21T10:00:00Z"));
        assertThat(KlineInterval.FIFTEEN_MINUTES.bucketStart(time))
                .isEqualTo(micros("2026-12-21T10:00:00Z"));
        assertThat(KlineInterval.ONE_HOUR.bucketStart(time))
                .isEqualTo(micros("2026-12-21T10:00:00Z"));
        assertThat(KlineInterval.TWELVE_HOURS.bucketStart(micros("2026-12-21T13:00:00Z")))
                .isEqualTo(micros("2026-12-21T12:00:00Z"));
        assertThat(KlineInterval.ONE_DAY.bucketStart(time))
                .isEqualTo(micros("2026-12-21T00:00:00Z"));
        assertThat(KlineInterval.ONE_MINUTE.nextBucket(micros("2026-12-21T10:00:00Z")))
                .isEqualTo(micros("2026-12-21T10:01:00Z"));
    }

    @Test
    void alignsMonthlyIntervalToUtcCalendarMonth() {
        assertThat(KlineInterval.ONE_MONTH.bucketStart(micros("2026-02-15T13:37:00Z")))
                .isEqualTo(micros("2026-02-01T00:00:00Z"));
        assertThat(KlineInterval.ONE_MONTH.bucketStart(micros("2026-12-31T23:59:59.999999Z")))
                .isEqualTo(micros("2026-12-01T00:00:00Z"));

        long feb = KlineInterval.ONE_MONTH.bucketStart(micros("2024-02-10T00:00:00Z"));
        long mar = KlineInterval.ONE_MONTH.nextBucket(feb);
        assertThat(mar).isEqualTo(micros("2024-03-01T00:00:00Z"));
        assertThat(mar - feb).isEqualTo(29L * 24 * 60 * 60 * 1_000_000L);

        long dec = KlineInterval.ONE_MONTH.bucketStart(micros("2026-12-05T00:00:00Z"));
        assertThat(KlineInterval.ONE_MONTH.nextBucket(dec))
                .isEqualTo(micros("2027-01-01T00:00:00Z"));
        assertThat(KlineInterval.ONE_MONTH.spanMicros()).isZero();
    }

    @Test
    void convertsBetweenInstantAndMicros() {
        Instant instant = Instant.parse("2026-12-21T10:00:37.123456789Z");
        long micros = KlineInterval.toMicros(instant);
        assertThat(micros).isEqualTo(micros("2026-12-21T10:00:37.123456Z"));
        assertThat(KlineInterval.toInstant(micros))
                .isEqualTo(Instant.parse("2026-12-21T10:00:37.123456Z"));
    }
}
