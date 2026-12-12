package com.exchange.wal;

/** One decoded WAL record. */
public record WalRecord(long sequence, int eventType, byte[] payload) {

    public WalRecord {
        if (sequence <= 0L) {
            throw new IllegalArgumentException("sequence must be > 0");
        }
        if (eventType <= 0) {
            throw new IllegalArgumentException("eventType must be > 0");
        }
        if (payload == null) {
            throw new IllegalArgumentException("payload must not be null");
        }
    }
}