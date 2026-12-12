package com.exchange.wal;

import java.nio.file.Path;
import java.util.List;

/** Result of scanning a WAL directory. */
public record WalReadResult(
        List<WalRecord> records,
        boolean tailTruncated,
        Path truncatedFile,
        long validBytes,
        int segmentCount) {

    public WalReadResult {
        records = List.copyOf(records);
    }

    public long lastSequence() {
        return records.isEmpty() ? 0L : records.get(records.size() - 1).sequence();
    }
}