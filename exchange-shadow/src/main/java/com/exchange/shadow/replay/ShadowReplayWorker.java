package com.exchange.shadow.replay;

import com.exchange.wal.SnapshotStore;
import com.exchange.wal.WalCorruptionException;
import com.exchange.wal.WalReadResult;
import com.exchange.wal.WalReader;
import com.exchange.wal.WalRecord;
import com.exchange.wal.WalStateMachine;
import java.nio.file.Path;

/**
 * Replays Order/Account WAL records into an independent shadow state machine.
 * The worker never writes to the source WAL; it only keeps its own snapshot.
 */
public final class ShadowReplayWorker {

    public record Progress(
            long appliedSequence,
            long appliedRecords,
            int replayedRecords,
            boolean sourceTailTruncated) {
    }

    private final WalStateMachine state;
    private final Path walDir;
    private final int shardId;
    private final SnapshotStore snapshots;
    private long appliedRecords;

    public ShadowReplayWorker(
            WalStateMachine state, Path walDir, int shardId, SnapshotStore snapshots) {
        this.state = state;
        this.walDir = walDir;
        this.shardId = shardId;
        this.snapshots = snapshots;
    }

    /** Loads the shadow's own snapshot (if any) and then catches up from the source WAL. */
    public Progress restore() {
        SnapshotStore.Snapshot snapshot = snapshots.load();
        if (snapshot != null) {
            state.restore(snapshot.payload());
            appliedRecords = snapshot.recordCount();
        }
        return catchUp();
    }

    /** Applies all source WAL records with sequence greater than the shadow's applied sequence. */
    public Progress catchUp() {
        WalReadResult readResult = new WalReader(walDir, shardId).readAll();
        long last = state.lastSequence();
        int replayed = 0;
        for (WalRecord record : readResult.records()) {
            if (record.sequence() <= last) {
                continue;
            }
            if (record.sequence() != last + 1L) {
                throw new WalCorruptionException("shadow replay sequence gap: expected "
                        + (last + 1L) + " got " + record.sequence());
            }
            state.apply(record);
            last = record.sequence();
            appliedRecords++;
            replayed++;
        }
        return new Progress(
                state.lastSequence(), appliedRecords, replayed, readResult.tailTruncated());
    }

    /** Writes an independent shadow snapshot at the shadow's applied sequence. */
    public Progress writeSnapshot() {
        snapshots.write(state.lastSequence(), appliedRecords, state.snapshotPayload());
        Progress last = catchUp();
        return new Progress(
                last.appliedSequence(), appliedRecords, 0, last.sourceTailTruncated());
    }

    public long appliedSequence() {
        return state.lastSequence();
    }

    public long appliedRecords() {
        return appliedRecords;
    }

    public long lag(long sourceCommittedSequence) {
        return Math.max(0L, sourceCommittedSequence - state.lastSequence());
    }

    public boolean isCaughtUp(long sourceCommittedSequence) {
        return state.lastSequence() >= sourceCommittedSequence;
    }

    public byte[] stateSnapshot() {
        return state.snapshotPayload();
    }

    public SnapshotStore snapshotStore() {
        return snapshots;
    }
}