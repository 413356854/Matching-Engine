package com.exchange.wal;

import java.nio.file.Path;

/** Snapshot + WAL replay recovery orchestration. */
public final class WalRecovery {

    private WalRecovery() {
    }

    public record RecoveryResult(int replayedRecords, long lastSequence, boolean tailTruncated) {
    }

    /**
     * Restores the machine from the snapshot (if any), replays WAL records with sequence
     * greater than the snapshot sequence, and repairs a torn tail before returning.
     */
    public static RecoveryResult recover(
            SnapshotStore snapshotStore, Path walDir, int shardId, WalStateMachine machine) {
        SnapshotStore.Snapshot snapshot = snapshotStore.load();
        long baseSequence = 0L;
        if (snapshot != null) {
            machine.restore(snapshot.payload());
            baseSequence = snapshot.sequence();
            if (shardId != snapshot.shardId()) {
                throw new WalCorruptionException(
                        "snapshot shard mismatch: expected " + shardId + " got " + snapshot.shardId());
            }
        }

        WalReader reader = new WalReader(walDir, shardId);
        WalReadResult readResult = reader.readAll();
        if (readResult.tailTruncated() && readResult.truncatedFile() != null) {
            WalFiles.truncate(readResult.truncatedFile(), readResult.validBytes());
        }

        long expected = baseSequence + 1L;
        int replayed = 0;
        for (WalRecord record : readResult.records()) {
            if (record.sequence() <= baseSequence) {
                continue;
            }
            if (record.sequence() != expected) {
                throw new WalCorruptionException("non-contiguous WAL sequence: expected "
                        + expected + " got " + record.sequence());
            }
            machine.apply(record);
            expected++;
            replayed++;
        }
        return new RecoveryResult(replayed, machine.lastSequence(), readResult.tailTruncated());
    }
}