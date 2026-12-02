package com.me.seq.server;

import com.me.seq.protocol.SeqProtocol;

/** WAL 参数。 */
public record WalConfig(
        int segmentRecords,
        int maxRecordBytes,
        long flushIntervalMicros,
        int flushBytes,
        int queueCapacity,
        boolean fsync) {

    public WalConfig {
        if (segmentRecords < 1) {
            throw new IllegalArgumentException("segmentRecords must be >= 1: " + segmentRecords);
        }
        if (maxRecordBytes < SeqProtocol.WAL_HEADER_LEN
                || maxRecordBytes > SeqProtocol.MAX_RECORD_BYTES) {
            throw new IllegalArgumentException("maxRecordBytes out of range: " + maxRecordBytes);
        }
        if (flushIntervalMicros < 0 || flushBytes < 0) {
            throw new IllegalArgumentException("flush interval/bytes must be >= 0");
        }
        if (queueCapacity < 1) {
            throw new IllegalArgumentException("queueCapacity must be >= 1: " + queueCapacity);
        }
    }

    /**
     * 默认按 writer 一次 drain（最多 4096 条）组提交；flushBytes/flushInterval 置 0 表示
     * 不额外切批。大批量场景可设 flushBytes（如 64KB）限制单次 fsync 的数据量。
     */
    public static WalConfig defaults() {
        return new WalConfig(1000, SeqProtocol.MAX_RECORD_BYTES, 0, 0, 1 << 16, true);
    }
}
