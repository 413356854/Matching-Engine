package com.exchange.wal;

/** WAL record format constants (phase 0 skeleton; writer/reader land in phase 3). */
public final class WalFormat {

    /** "WAL1" */
    public static final int MAGIC = 0x57414C31;
    public static final short FORMAT_VERSION = 1;

    /** magic(4) + formatVersion(2) + shardId(4) + sequence(8) + eventType(2) + eventLength(4) + crc32c(4). */
    public static final int HEADER_LENGTH = 4 + 2 + 4 + 8 + 2 + 4 + 4;

    public static final int DEFAULT_SEGMENT_BYTES = 128 * 1024 * 1024;

    private WalFormat() {
    }
}