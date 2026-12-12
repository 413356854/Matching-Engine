package com.exchange.wal;

import static org.assertj.core.api.Assertions.assertThat;

import java.nio.file.Path;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** Phase 3 baseline: WAL append + group commit throughput/fync latency on this machine. */
class WalGroupCommitBaselineTest {

    @TempDir
    Path tempDir;

    @Test
    void groupCommitBaseline() {
        int records = 5_000;
        int batch = 64;
        WalConfig config = new WalConfig(4 * 1024 * 1024, batch, 0L, 1024);
        Path walDir = tempDir.resolve("wal-perf");
        byte[] payload = new byte[64];

        long start = System.nanoTime();
        try (WalWriter writer = new WalWriter(walDir, 1, config)) {
            for (int i = 1; i <= records; i++) {
                writer.append(i, 1, payload);
            }
            writer.commit();
            long elapsed = System.nanoTime() - start;
            double recordsPerSecond = records / (elapsed / 1_000_000_000.0);
            double avgForceMillis = writer.forceCount() == 0
                    ? 0.0
                    : (writer.lastForceDurationNanos() / 1_000_000.0);
            System.out.printf(
                    "[perf] WAL group commit: %.0f records/s, forceCount=%d, lastForce=%.2f ms%n",
                    recordsPerSecond, writer.forceCount(), avgForceMillis);

            assertThat(writer.committedSequence()).isEqualTo((long) records);
            assertThat(writer.forceCount()).isEqualTo((records + batch - 1) / batch);
            assertThat(recordsPerSecond).isGreaterThan(5_000.0);
        }

        WalReadResult result = new WalReader(walDir, 1).readAll();
        assertThat(result.records()).hasSize(records);
        assertThat(result.tailTruncated()).isFalse();
    }
}