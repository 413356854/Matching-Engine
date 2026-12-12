package com.exchange.wal;

import static org.assertj.core.api.Assertions.assertThat;

import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class WalWriterReaderTest {

    @TempDir
    Path tempDir;

    @Test
    void appendCommitReadAndSegmentRolling() {
        WalConfig config = new WalConfig(256, 64, 0L, 1024);
        Path walDir = tempDir.resolve("wal");
        try (WalWriter writer = new WalWriter(walDir, 3, config)) {
            for (int i = 1; i <= 12; i++) {
                writer.append(i, 1, ("payload-" + i).getBytes(StandardCharsets.UTF_8));
            }
            assertThat(writer.pendingRecords()).isEqualTo(6L);
            writer.commit();
            assertThat(writer.committedSequence()).isEqualTo(12L);
            assertThat(writer.forceCount()).isEqualTo(2L);
        }

        WalReadResult result = new WalReader(walDir, 3).readAll();
        assertThat(result.tailTruncated()).isFalse();
        assertThat(result.records()).hasSize(12);
        assertThat(result.segmentCount()).isGreaterThanOrEqualTo(2);
        for (int i = 1; i <= 12; i++) {
            WalRecord record = result.records().get(i - 1);
            assertThat(record.sequence()).isEqualTo(i);
            assertThat(new String(record.payload(), StandardCharsets.UTF_8))
                    .isEqualTo("payload-" + i);
        }
    }

    @Test
    void groupCommitWaitsForBatchOrExplicitCommit() {
        WalConfig config = new WalConfig(4096, 4, 0L, 1024);
        Path walDir = tempDir.resolve("wal");
        try (WalWriter writer = new WalWriter(walDir, 1, config)) {
            writer.append(1, 1, WalTestSupport.payload("a"));
            writer.append(2, 1, WalTestSupport.payload("b"));
            assertThat(writer.pendingRecords()).isEqualTo(2L);
            assertThat(writer.committedSequence()).isZero();
            assertThat(writer.forceCount()).isZero();

            writer.append(3, 1, WalTestSupport.payload("c"));
            writer.append(4, 1, WalTestSupport.payload("d"));
            assertThat(writer.pendingRecords()).isZero();
            assertThat(writer.committedSequence()).isEqualTo(4L);
            assertThat(writer.forceCount()).isEqualTo(1L);

            writer.append(5, 1, WalTestSupport.payload("e"));
            writer.commit();
            assertThat(writer.committedSequence()).isEqualTo(5L);
        }
        WalReadResult result = new WalReader(walDir, 1).readAll();
        assertThat(result.records()).extracting(WalRecord::sequence)
                .containsExactly(1L, 2L, 3L, 4L, 5L);
    }

    @Test
    void reopenAppendsToExistingWal() {
        WalConfig config = new WalConfig(4096, 64, 0L, 1024);
        Path walDir = tempDir.resolve("wal");
        try (WalWriter writer = new WalWriter(walDir, 7, config)) {
            writer.append(1, 1, WalTestSupport.payload("one"));
            writer.append(2, 2, WalTestSupport.payload("two"));
            writer.commit();
        }
        try (WalWriter writer = new WalWriter(walDir, 7, config)) {
            writer.append(3, 3, WalTestSupport.payload("three"));
            writer.commit();
        }
        List<WalRecord> records = new WalReader(walDir, 7).readAll().records();
        assertThat(records).extracting(WalRecord::sequence).containsExactly(1L, 2L, 3L);
        assertThat(records).extracting(WalRecord::eventType).containsExactly(1, 2, 3);
    }
}