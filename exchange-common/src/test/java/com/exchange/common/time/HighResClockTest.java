package com.exchange.common.time;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Instant;
import org.junit.jupiter.api.Test;

class HighResClockTest {

    @Test
    void epochMicrosIsHighResolutionAndCloseToWallClock() {
        long clockMicros = HighResClock.epochMicros();
        // 绝对值与系统 wall clock 近似对齐（启动锚定误差容忍 1s）。
        assertThat(Math.abs(clockMicros / 1_000L - System.currentTimeMillis()))
                .isLessThan(1_000L);

        // 高精度时钟不是毫秒截断：单调递增，且短时间忙等即可观察到小于 1ms 的微秒增量。
        long previous = clockMicros;
        boolean advancedSubMillisecond = false;
        long deadline = System.nanoTime() + 5_000_000L;
        while (System.nanoTime() < deadline) {
            long current = HighResClock.epochMicros();
            assertThat(current).isGreaterThanOrEqualTo(previous);
            if (current > previous && current - previous < 1_000L) {
                advancedSubMillisecond = true;
                break;
            }
            previous = current;
        }
        assertThat(advancedSubMillisecond).isTrue();
    }

    @Test
    void normalizesMillisMicrosAndNanos() {
        long millis = 1_700_000_000_000L;
        assertThat(HighResClock.normalizeEpochMicros(millis)).isEqualTo(millis * 1_000L);
        assertThat(HighResClock.normalizeEpochMicros(millis * 1_000L))
                .isEqualTo(millis * 1_000L);
        assertThat(HighResClock.normalizeEpochMicros(millis * 1_000_000L))
                .isEqualTo(millis * 1_000L);
        assertThat(HighResClock.normalizeEpochMicros(0L)).isZero();
        assertThat(HighResClock.normalizeEpochMicros(1L)).isZero();
    }

    @Test
    void convertsEpochMicrosToIsoInstant() {
        long micros = 1_700_000_000_123_456L;
        Instant instant = HighResClock.instantOfMicros(micros);
        assertThat(instant.getEpochSecond()).isEqualTo(1_700_000_000L);
        assertThat(instant.getNano()).isEqualTo(123_456_000);
        assertThat(HighResClock.isoOfMicros(micros))
                .isEqualTo("2023-11-14T22:13:20.123456Z");
        assertThat(HighResClock.elapsedMicros(100L, 90L)).isZero();
        assertThat(HighResClock.elapsedMicros(100L, 160L)).isEqualTo(60L);
    }

    @Test
    void monotonicTimestampsConvertAndCarryTagRoundTrip() {
        long nano1 = HighResClock.monotonicNanos();
        long nano2 = nano1 + 1_234_567L;
        assertThat(HighResClock.elapsedNanosToMicros(nano1, nano2)).isEqualTo(1_234L);
        assertThat(HighResClock.epochMicrosOf(nano2) - HighResClock.epochMicrosOf(nano1))
                .isBetween(1_234L, 1_235L);
        // 非法顺序返回 0。
        assertThat(HighResClock.elapsedNanosToMicros(nano2, nano1)).isZero();

        long tagged = HighResClock.tagMonotonicNanos(nano1);
        assertThat(tagged).isPositive();
        assertThat(HighResClock.isTaggedMonotonic(tagged)).isTrue();
        assertThat(HighResClock.untagMonotonicNanos(tagged)).isEqualTo(nano1);
        // 普通 epoch 毫秒/微秒时间戳不带单调标记。
        assertThat(HighResClock.isTaggedMonotonic(1_700_000_000_000L)).isFalse();
        assertThat(HighResClock.isTaggedMonotonic(1_700_000_000_000_000L)).isFalse();
    }
}
