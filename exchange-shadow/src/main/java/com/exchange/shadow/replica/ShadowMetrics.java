package com.exchange.shadow.replica;

import com.exchange.shadow.status.ShadowStatus;

/** Observability snapshot for a shadow replica. */
public record ShadowMetrics(
        ShadowStatus status,
        long appliedSequence,
        long appliedRecords,
        long sourceCommittedSequence,
        long lag,
        long rpo,
        long lastReconciledSequence,
        long mismatchCount,
        long lastMismatchSequence) {
}