package com.exchange.wal.aeron;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;

/** Order WAL 自适应凑批等待时长：批记录数/100 ms，上限为配置的 10ms。 */
class WalServiceAdaptiveWaitTest {

    private static final long MAX_10_MS = 10_000_000L;

    @Test
    void computesBatchRecordCountOver100MsCappedAtConfiguredMaximum() {
        assertThat(WalService.adaptiveOrderBatchWaitNanos(0, MAX_10_MS)).isZero();
        assertThat(WalService.adaptiveOrderBatchWaitNanos(-1, MAX_10_MS)).isZero();
        assertThat(WalService.adaptiveOrderBatchWaitNanos(1, MAX_10_MS))
                .isEqualTo(10_000L);
        assertThat(WalService.adaptiveOrderBatchWaitNanos(100, MAX_10_MS))
                .isEqualTo(1_000_000L);
        assertThat(WalService.adaptiveOrderBatchWaitNanos(250, MAX_10_MS))
                .isEqualTo(2_500_000L);
        assertThat(WalService.adaptiveOrderBatchWaitNanos(1000, MAX_10_MS))
                .isEqualTo(MAX_10_MS);
        assertThat(WalService.adaptiveOrderBatchWaitNanos(5000, MAX_10_MS))
                .isEqualTo(MAX_10_MS);
        // 配置上限为 0/更小时按上限截断。
        assertThat(WalService.adaptiveOrderBatchWaitNanos(500, 0L)).isZero();
        assertThat(WalService.adaptiveOrderBatchWaitNanos(500, 2_000_000L))
                .isEqualTo(2_000_000L);
    }
}
