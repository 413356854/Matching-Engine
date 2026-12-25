package com.exchange.wal;

import java.nio.file.Path;
import java.util.List;

/**
 * Result of scanning a WAL directory.
 *
 * <p>{@link #records()} 为逐条记录视图（队列消息 WAL 会把批次帧按批内顺序展开为逐条记录，
 * 批内记录共享该批次的 {@code sequence}）；{@link #batches()} 为队列消息 WAL 的批次列表，
 * 保留 {@code sequence/recordCount/records/typeSource/slotSource} 元信息。
 * 旧业务 WAL（{@link WalReader}）没有批次概念，{@code batches} 为空。</p>
 */
public record WalReadResult(
        List<WalRecord> records,
        boolean tailTruncated,
        Path truncatedFile,
        long validBytes,
        int segmentCount,
        List<WalBatchRecord> batches) {

    public WalReadResult {
        records = List.copyOf(records);
        batches = List.copyOf(batches);
    }

    /** 兼容旧业务 WAL 读取结果（无批次元信息）。 */
    public WalReadResult(
            List<WalRecord> records,
            boolean tailTruncated,
            Path truncatedFile,
            long validBytes,
            int segmentCount) {
        this(records, tailTruncated, truncatedFile, validBytes, segmentCount, List.of());
    }

    public long lastSequence() {
        return records.isEmpty() ? 0L : records.get(records.size() - 1).sequence();
    }

    /** 队列消息 WAL 批次数量（旧业务 WAL 为 0）。 */
    public int batchCount() {
        return batches.size();
    }
}
