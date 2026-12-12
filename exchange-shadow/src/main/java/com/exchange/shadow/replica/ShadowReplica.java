package com.exchange.shadow.replica;

import com.exchange.common.metrics.CoreMetrics;
import com.exchange.shadow.reconcile.Reconciler;
import com.exchange.shadow.replay.ShadowReplayWorker;
import com.exchange.shadow.status.ShadowStatus;

/**
 * Shadow replica orchestration: catch up, compare state hash with the primary at the same
 * sequence, expose LAGGING/SYNCED/READY/MISMATCH and lag/RPO metrics.
 */
public final class ShadowReplica {

    /** Primary-side access used for reconciliation (snapshot at committed sequence). */
    public interface PrimaryStateSource {
        long committedSequence();

        byte[] stateSnapshot();
    }

    private final ShadowReplayWorker worker;
    private final PrimaryStateSource primary;
    private ShadowStatus status = ShadowStatus.LAGGING;
    private long sourceCommittedSequence;
    private long lag;
    private long lastReconciledSequence;
    private long mismatchCount;
    private long lastMismatchSequence;

    public ShadowReplica(ShadowReplayWorker worker, PrimaryStateSource primary) {
        this.worker = worker;
        this.primary = primary;
    }

    /** Restores from the shadow's snapshot and performs the first catch-up + reconciliation. */
    public ShadowMetrics start() {
        worker.restore();
        return refresh();
    }

    /** Catch up to the source WAL and reconcile the state hash at the shadow's sequence. */
    public ShadowMetrics refresh() {
        worker.catchUp();
        sourceCommittedSequence = primary.committedSequence();
        lag = worker.lag(sourceCommittedSequence);
        CoreMetrics.shadowLag(lag);
        if (lag > 0L) {
            status = ShadowStatus.LAGGING;
        } else {
            Reconciler.Result result =
                    Reconciler.compare(primary.stateSnapshot(), worker.stateSnapshot());
            if (result.match()) {
                status = ShadowStatus.READY;
                lastReconciledSequence = worker.appliedSequence();
            } else {
                status = ShadowStatus.MISMATCH;
                CoreMetrics.shadowMismatch();
                mismatchCount++;
                lastMismatchSequence = worker.appliedSequence();
            }
        }
        return metrics();
    }

    /** Persists the shadow's own snapshot (sequence = applied sequence, never copied). */
    public void snapshot() {
        worker.writeSnapshot();
    }

    public ShadowMetrics metrics() {
        return new ShadowMetrics(
                status,
                worker.appliedSequence(),
                worker.appliedRecords(),
                sourceCommittedSequence,
                lag,
                lag,
                lastReconciledSequence,
                mismatchCount,
                lastMismatchSequence);
    }

    public ShadowStatus status() {
        return status;
    }

    public ShadowReplayWorker worker() {
        return worker;
    }
}