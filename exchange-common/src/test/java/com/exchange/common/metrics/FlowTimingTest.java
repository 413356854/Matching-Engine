package com.exchange.common.metrics;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import org.junit.jupiter.api.Test;

class FlowTimingTest {

    @Test
    void accumulatesDirectAndBatchedDurationsWithExactCountsAndMax() {
        FlowTiming timing = new FlowTiming();
        FlowTiming.Batch batch = new FlowTiming.Batch();

        timing.record(1_000L);
        batch.add(2_000L);
        batch.add(7_000L);
        batch.add(3_000L);
        batch.flushTo(timing);
        batch.flushTo(timing); // flushed/empty batch must not double count

        FlowTiming.Snapshot snapshot = timing.snapshot();
        assertThat(snapshot.count()).isEqualTo(4L);
        assertThat(snapshot.totalNanos()).isEqualTo(13_000L);
        assertThat(snapshot.maxNanos()).isEqualTo(7_000L);
        assertThat(snapshot.totalMs()).isEqualTo(0.013);
        assertThat(snapshot.avgUs()).isEqualTo(3.25);
        assertThat(snapshot.maxMs()).isEqualTo(0.007);
        assertThat(batch.isEmpty()).isTrue();
    }

    @Test
    void emptyTimingIsZeroAndInvalidBatchIsRejected() {
        FlowTiming timing = new FlowTiming();
        assertThat(timing.snapshot().count()).isZero();
        assertThat(timing.snapshot().totalNanos()).isZero();
        assertThat(timing.snapshot().avgUs()).isZero();
        assertThat(timing.snapshot().maxMs()).isZero();

        assertThatThrownBy(() -> timing.recordBatch(1L, 10L, 11L))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> timing.recordBatch(1L, -1L, 0L))
                .isInstanceOf(IllegalArgumentException.class);
    }
}
