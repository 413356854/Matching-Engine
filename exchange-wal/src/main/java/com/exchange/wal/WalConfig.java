package com.exchange.wal;

/** Writer/group-commit configuration. */
public record WalConfig(int segmentBytes, int batchRecords, long maxGroupWaitMicros, int maxPayloadBytes) {

    public static WalConfig defaults() {
        return new WalConfig(
                WalFormat.DEFAULT_SEGMENT_BYTES, 128, 1_000L, WalFormat.DEFAULT_MAX_PAYLOAD_BYTES);
    }

    public WalConfig {
        if (segmentBytes < WalFormat.RECORD_OVERHEAD * 2) {
            throw new IllegalArgumentException("segmentBytes too small: " + segmentBytes);
        }
        if (batchRecords < 1) {
            throw new IllegalArgumentException("batchRecords must be >= 1");
        }
        if (maxGroupWaitMicros < 0L) {
            throw new IllegalArgumentException("maxGroupWaitMicros must be >= 0");
        }
        if (maxPayloadBytes < 1) {
            throw new IllegalArgumentException("maxPayloadBytes must be >= 1");
        }
    }
}