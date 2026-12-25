package com.exchange.wal;

import static org.assertj.core.api.Assertions.assertThat;

import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.concurrent.locks.LockSupport;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** Slot writer 调用 writer.forceIfDue() 的触发规则。 */
class MessageWalWriterForceTest {

    @TempDir
    Path tempDir;

    @Test
    void batchThresholdForcesEvenWhenIntervalIsLong() {
        byte[] payload = "payload".getBytes(StandardCharsets.UTF_8);
        try (MessageWalWriter writer = new MessageWalWriter(
                tempDir, MessageWalKind.ORDER, 0, 1_000_000)) {
            for (long sequence = 1; sequence <= MessageWalWriter.FORCE_BATCH_RECORDS; sequence++) {
                writer.append(sequence, payload);
            }

            assertThat(writer.forceIfDue(60_000_000_000L)).isTrue();
            assertThat(writer.forceCount()).isEqualTo(1L);
            assertThat(writer.pendingRecords()).isZero();
        }
    }

    @Test
    void intervalForcesBelowBatchThreshold() {
        byte[] payload = "payload".getBytes(StandardCharsets.UTF_8);
        try (MessageWalWriter writer = new MessageWalWriter(
                tempDir, MessageWalKind.ACCOUNT, 0, 1_000_000)) {
            writer.append(1L, payload);

            assertThat(writer.forceIfDue(20_000_000L)).isFalse();
            assertThat(writer.nanosUntilForce(20_000_000L))
                    .isPositive()
                    .isLessThanOrEqualTo(20_000_000L);
            boolean forced = false;
            long deadline = System.nanoTime() + 500_000_000L;
            while (!(forced = writer.forceIfDue(20_000_000L))
                    && System.nanoTime() < deadline) {
                // Windows 的 parkNanos 可能提前返回，以实际单调时钟到期为准重试。
                LockSupport.parkNanos(1_000_000L);
            }
            assertThat(forced).isTrue();
            assertThat(writer.pendingRecords()).isZero();
        }
    }

    @Test
    void customBatchThresholdForcesAtConfiguredBatch() {
        byte[] payload = "payload".getBytes(StandardCharsets.UTF_8);
        try (MessageWalWriter writer = new MessageWalWriter(
                tempDir, MessageWalKind.ORDER, 0, 1_000_000,
                WalFormat.DEFAULT_MAX_PAYLOAD_BYTES, 4)) {
            for (long sequence = 1; sequence <= 3; sequence++) {
                writer.append(sequence, payload);
            }
            assertThat(writer.forceIfDue(60_000_000_000L)).isFalse();
            writer.append(4, payload);
            assertThat(writer.forceIfDue(60_000_000_000L)).isTrue();
            assertThat(writer.forceCount()).isEqualTo(1L);
            assertThat(writer.forceBatchRecords()).isEqualTo(4);
        }
    }

    @Test
    void doesNotForceBelowBatchBeforeInterval() {
        byte[] payload = "payload".getBytes(StandardCharsets.UTF_8);
        try (MessageWalWriter writer = new MessageWalWriter(
                tempDir, MessageWalKind.ORDER, 1, 1_000_000)) {
            writer.append(1L, payload);

            assertThat(writer.forceIfDue(2_000_000_000L)).isFalse();
            assertThat(writer.pendingRecords()).isEqualTo(1L);
        }
    }
}
