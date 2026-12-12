package com.exchange.wal;

/**
 * WAL record format constants.
 *
 * <pre>
 * record := header(24) + payload(length) + crc32c(4)
 * header := magic:int | formatVersion:short | shardId:int | sequence:long | eventType:short | length:int
 * </pre>
 */
public final class WalFormat {

    /** "WAL1" */
    public static final int MAGIC = 0x57414C31;
    public static final short FORMAT_VERSION = 1;

    public static final int HEADER_LENGTH = 4 + 2 + 4 + 8 + 2 + 4;
    public static final int CRC_LENGTH = 4;
    public static final int RECORD_OVERHEAD = HEADER_LENGTH + CRC_LENGTH;

    public static final int DEFAULT_SEGMENT_BYTES = 128 * 1024 * 1024;
    public static final int DEFAULT_MAX_PAYLOAD_BYTES = 4 * 1024 * 1024;

    private WalFormat() {
    }
}