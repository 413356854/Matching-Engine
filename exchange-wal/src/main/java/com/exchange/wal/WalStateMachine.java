package com.exchange.wal;

/** State machine that can be restored from a snapshot and advanced by WAL records. */
public interface WalStateMachine {

    void restore(byte[] snapshotPayload);

    void apply(WalRecord record);

    byte[] snapshotPayload();

    long lastSequence();
}