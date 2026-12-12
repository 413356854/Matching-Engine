package com.exchange.wal;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class WalRecoveryTest {

    private static final class RecordingMachine implements WalStateMachine {
        private final List<Long> applied = new ArrayList<>();
        private long last;

        @Override
        public void restore(byte[] snapshotPayload) {
            applied.clear();
            last = 0L;
            String text = new String(snapshotPayload, StandardCharsets.UTF_8);
            if (!text.isEmpty()) {
                for (String part : text.split(",")) {
                    long sequence = Long.parseLong(part);
                    applied.add(sequence);
                    last = sequence;
                }
            }
        }

        @Override
        public void apply(WalRecord record) {
            applied.add(record.sequence());
            last = record.sequence();
        }

        @Override
        public byte[] snapshotPayload() {
            StringBuilder builder = new StringBuilder();
            for (int i = 0; i < applied.size(); i++) {
                if (i > 0) {
                    builder.append(',');
                }
                builder.append(applied.get(i));
            }
            return builder.toString().getBytes(StandardCharsets.UTF_8);
        }

        @Override
        public long lastSequence() {
            return last;
        }

        List<Long> applied() {
            return applied;
        }
    }

    @TempDir
    Path tempDir;

    private static WalConfig config() {
        return new WalConfig(4096, 64, 0L, 1024);
    }

    private Path writeWal(int shardId, int count) {
        Path walDir = tempDir.resolve("wal-" + shardId);
        try (WalWriter writer = new WalWriter(walDir, shardId, config())) {
            for (int i = 1; i <= count; i++) {
                writer.append(i, 1, WalTestSupport.payload("e" + i));
            }
            writer.commit();
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
        return walDir;
    }

    @Test
    void snapshotPlusWalReplayRestoresState() {
        Path walDir = writeWal(1, 10);
        Path snapshotDir = tempDir.resolve("snap-1");
        SnapshotStore snapshots = new SnapshotStore(snapshotDir, 1);
        snapshots.write(5L, 5L, "1,2,3,4,5".getBytes(StandardCharsets.UTF_8));

        RecordingMachine machine = new RecordingMachine();
        WalRecovery.RecoveryResult result =
                WalRecovery.recover(snapshots, walDir, 1, machine);

        assertThat(machine.applied()).containsExactly(1L, 2L, 3L, 4L, 5L, 6L, 7L, 8L, 9L, 10L);
        assertThat(result.replayedRecords()).isEqualTo(5);
        assertThat(result.lastSequence()).isEqualTo(10L);
        assertThat(result.tailTruncated()).isFalse();
    }

    @Test
    void tailTruncationIsRepairedThenRecoveryContinues() throws Exception {
        Path walDir = writeWal(2, 10);
        Path snapshotDir = tempDir.resolve("snap-2");
        SnapshotStore snapshots = new SnapshotStore(snapshotDir, 2);
        snapshots.write(5L, 5L, "1,2,3,4,5".getBytes(StandardCharsets.UTF_8));
        Path segment = WalTestSupport.lastSegment(walDir);
        long validSize = Files.size(segment);
        WalTestSupport.appendBytes(segment, new byte[] {9, 9, 9});

        RecordingMachine machine = new RecordingMachine();
        WalRecovery.RecoveryResult result = WalRecovery.recover(snapshots, walDir, 2, machine);
        assertThat(result.tailTruncated()).isTrue();
        assertThat(machine.applied()).hasSize(10);
        assertThat(Files.size(segment)).isEqualTo(validSize);

        try (WalWriter writer = new WalWriter(walDir, 2, config())) {
            writer.append(11L, 1, WalTestSupport.payload("e11"));
            writer.commit();
        }
        RecordingMachine again = new RecordingMachine();
        WalRecovery.RecoveryResult second = WalRecovery.recover(snapshots, walDir, 2, again);
        assertThat(second.tailTruncated()).isFalse();
        assertThat(second.replayedRecords()).isEqualTo(6);
        assertThat(again.applied()).containsExactly(1L, 2L, 3L, 4L, 5L, 6L, 7L, 8L, 9L, 10L, 11L);
    }

    @Test
    void midStreamCorruptionFailsRecovery() throws Exception {
        Path walDir = writeWal(3, 5);
        WalTestSupport.flipByte(WalTestSupport.lastSegment(walDir), WalFormat.HEADER_LENGTH + 1L);
        SnapshotStore snapshots = new SnapshotStore(tempDir.resolve("snap-3"), 3);
        assertThatThrownBy(() -> WalRecovery.recover(snapshots, walDir, 3, new RecordingMachine()))
                .isInstanceOf(WalCorruptionException.class);
    }

    @Test
    void nonContiguousSequenceFailsRecovery() {
        Path walDir = tempDir.resolve("wal-noncontiguous");
        try (WalWriter writer = new WalWriter(walDir, 4, config())) {
            writer.append(1L, 1, WalTestSupport.payload("a"));
            writer.append(2L, 1, WalTestSupport.payload("b"));
            writer.append(4L, 1, WalTestSupport.payload("d"));
            writer.commit();
        }
        SnapshotStore snapshots = new SnapshotStore(tempDir.resolve("snap-4"), 4);
        assertThatThrownBy(() -> WalRecovery.recover(snapshots, walDir, 4, new RecordingMachine()))
                .isInstanceOf(WalCorruptionException.class)
                .hasMessageContaining("non-contiguous");
    }

    @Test
    void corruptSnapshotFailsBeforeReplay() throws Exception {
        Path walDir = writeWal(5, 2);
        Path snapshotDir = tempDir.resolve("snap-5");
        SnapshotStore snapshots = new SnapshotStore(snapshotDir, 5);
        snapshots.write(1L, 1L, new byte[] {1, 2, 3});
        WalTestSupport.flipByte(snapshots.snapshotFile(), 70L);
        assertThatThrownBy(() -> WalRecovery.recover(snapshots, walDir, 5, new RecordingMachine()))
                .isInstanceOf(WalCorruptionException.class);
    }
}