package com.exchange.shadow.status;

/** Shadow replica lifecycle/health states. */
public enum ShadowStatus {
    /** Shadow is behind the primary committed sequence. */
    LAGGING,
    /** Shadow caught up but reconciliation has not confirmed the latest sequence yet. */
    SYNCED,
    /** Shadow caught up and state hash matches the primary at the reconciled sequence. */
    READY,
    /** State hash mismatch detected; shadow must not take over. */
    MISMATCH;

    public boolean isReadyForTakeover() {
        return this == READY;
    }
}