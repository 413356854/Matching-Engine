package com.exchange.common.metrics;

import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.LongAdder;

/**
 * Low-overhead cumulative timing for one hot-path flow.
 *
 * <p>A worker thread accumulates individual durations in its own
 * {@link Batch} and flushes once per input batch. This keeps the per-record
 * instrumentation to two clock reads plus local long writes; the shared
 * adders and the max update are touched only once per batch.</p>
 */
public final class FlowTiming {

    private final LongAdder count = new LongAdder();
    private final LongAdder totalNanos = new LongAdder();
    private final AtomicLong maxNanos = new AtomicLong();

    /** Records one duration directly. Prefer {@link Batch} on hot paths. */
    public void record(long durationNanos) {
        recordBatch(1L, durationNanos, durationNanos);
    }

    /**
     * Flushes a worker-local batch into the cross-thread cumulative values.
     * Empty batches are ignored.
     */
    public void recordBatch(long batchCount, long batchTotalNanos, long batchMaxNanos) {
        if (batchCount <= 0L) {
            return;
        }
        if (batchTotalNanos < 0L || batchMaxNanos < 0L
                || batchMaxNanos > batchTotalNanos) {
            throw new IllegalArgumentException(
                    "invalid timing batch: count=" + batchCount
                            + " totalNanos=" + batchTotalNanos
                            + " maxNanos=" + batchMaxNanos);
        }
        count.add(batchCount);
        totalNanos.add(batchTotalNanos);
        long previous = maxNanos.get();
        while (batchMaxNanos > previous
                && !maxNanos.compareAndSet(previous, batchMaxNanos)) {
            previous = maxNanos.get();
        }
    }

    public Snapshot snapshot() {
        return new Snapshot(count.sum(), totalNanos.sum(), maxNanos.get());
    }

    /** Immutable view used by JSON endpoints and tests. */
    public record Snapshot(long count, long totalNanos, long maxNanos) {

        public double totalMs() {
            return totalNanos / 1_000_000.0;
        }

        public double avgUs() {
            return count == 0L ? 0.0 : totalNanos / 1_000.0 / count;
        }

        public double maxMs() {
            return maxNanos / 1_000_000.0;
        }
    }

    /**
     * Worker-confined accumulator. One instance must only be mutated by the
     * thread that owns the corresponding {@link FlowTiming}.
     */
    public static final class Batch {

        private long count;
        private long totalNanos;
        private long maxNanos;

        public void add(long durationNanos) {
            count++;
            totalNanos += durationNanos;
            if (durationNanos > maxNanos) {
                maxNanos = durationNanos;
            }
        }

        public boolean isEmpty() {
            return count == 0L;
        }

        public void flushTo(FlowTiming target) {
            if (count == 0L) {
                return;
            }
            target.recordBatch(count, totalNanos, maxNanos);
            count = 0L;
            totalNanos = 0L;
            maxNanos = 0L;
        }
    }
}
