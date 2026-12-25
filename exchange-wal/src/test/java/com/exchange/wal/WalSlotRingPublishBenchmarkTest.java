package com.exchange.wal;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import org.junit.jupiter.api.Test;

/**
 * {@link WalSlotRing#tryPublish(long, byte[])} 发布耗时基准。
 *
 * <p>两个用例分别测量：同一个 payload 连续发布 10 万次；以及一个包装 1,000 条消息的
 * {@link BatchRecord} 连续发布 100 次。计时只覆盖 {@code tryPublish} 调用，
 * 不含 Ring 创建、批次组装/编码和 writer 消费。</p>
 */
class WalSlotRingPublishBenchmarkTest {

    private static final int RING_CAPACITY = 131_072;
    private static final int PAYLOAD_BYTES = 64;
    private static final int SINGLE_PUBLISHES = 100_000;
    private static final int BATCH_PUBLISHES = 100;
    private static final int WARMUP_PUBLISHES = 50_000;

    @Test
    void publishSamePayload100kTimes() {
        byte[] payload = new byte[PAYLOAD_BYTES];
        warmUp(payload);

        try (WalSlotRing ring = new WalSlotRing(
                "test-ring-publish-100k-" + System.nanoTime(), RING_CAPACITY)) {
            long startNanos = System.nanoTime();
            for (int i = 0; i < SINGLE_PUBLISHES; i++) {
                if (!ring.tryPublish(i + 1L, payload)) {
                    throw new AssertionError("publish failed at iteration " + i);
                }
            }
            long elapsedNanos = System.nanoTime() - startNanos;

            assertThat(ring.publishedCursor()).isEqualTo(SINGLE_PUBLISHES - 1L);
            assertThat(ring.size()).isEqualTo(SINGLE_PUBLISHES);
            assertThat(ring.payloadAt(0L)).isSameAs(payload);
            assertThat(ring.payloadAt(SINGLE_PUBLISHES - 1L)).isSameAs(payload);
            printResult(
                    "single", SINGLE_PUBLISHES, 1, PAYLOAD_BYTES, elapsedNanos);
        }
    }

    @Test
    void publishBatchRecord100Times() {
        byte[] payload = new byte[PAYLOAD_BYTES];
        List<byte[]> payloads = new ArrayList<>(BatchRecord.DEFAULT_SIZE);
        for (int i = 0; i < BatchRecord.DEFAULT_SIZE; i++) {
            payloads.add(payload);
        }
        BatchRecord batch = new BatchRecord(payloads);
        byte[] batchPayload = batch.encode();
        assertThat(batch.payloads()).hasSize(BatchRecord.DEFAULT_SIZE);
        warmUp(batchPayload);

        try (WalSlotRing ring = new WalSlotRing(
                "test-ring-publish-batch-" + System.nanoTime(), RING_CAPACITY)) {
            long startNanos = System.nanoTime();
            for (int i = 0; i < BATCH_PUBLISHES; i++) {
                if (!ring.tryPublish(i + 1L, batchPayload)) {
                    throw new AssertionError("publish failed at iteration " + i);
                }
            }
            long elapsedNanos = System.nanoTime() - startNanos;

            assertThat(ring.publishedCursor()).isEqualTo(BATCH_PUBLISHES - 1L);
            assertThat(ring.size()).isEqualTo((long) BATCH_PUBLISHES);
            assertThat(ring.payloadAt(0L)).isSameAs(batchPayload);
            assertThat(ring.payloadAt(BATCH_PUBLISHES - 1L)).isSameAs(batchPayload);
            printResult(
                    "batch",
                    BATCH_PUBLISHES,
                    BatchRecord.DEFAULT_SIZE,
                    batchPayload.length,
                    elapsedNanos);
        }
    }

    private static void warmUp(byte[] payload) {
        try (WalSlotRing ring = new WalSlotRing(
                "test-ring-publish-warmup-" + System.nanoTime(), 65_536)) {
            for (int i = 0; i < WARMUP_PUBLISHES; i++) {
                if (!ring.tryPublish(i + 1L, payload)) {
                    throw new AssertionError("warmup publish failed at iteration " + i);
                }
            }
        }
    }

    private static void printResult(
            String mode,
            int publishes,
            int recordsPerPublish,
            int payloadBytes,
            long elapsedNanos) {
        long records = (long) publishes * recordsPerPublish;
        double elapsedMs = elapsedNanos / 1_000_000.0;
        double nsPerPublish = (double) elapsedNanos / publishes;
        double nsPerRecord = (double) elapsedNanos / records;
        double publishesPerSecond = publishes / (elapsedNanos / 1_000_000_000.0);
        double recordsPerSecond = records / (elapsedNanos / 1_000_000_000.0);
        System.out.printf(
                Locale.ROOT,
                "[perf] WalSlotRing.tryPublish mode=%s publishes=%d recordsPerPublish=%d "
                        + "payloadBytes=%d elapsed=%.3fms avgPublish=%.1fns avgRecord=%.2fns "
                        + "publishesPerSecond=%.0f recordsPerSecond=%.0f%n",
                mode,
                publishes,
                recordsPerPublish,
                payloadBytes,
                elapsedMs,
                nsPerPublish,
                nsPerRecord,
                publishesPerSecond,
                recordsPerSecond);
    }
}
