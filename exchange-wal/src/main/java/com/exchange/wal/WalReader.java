package com.exchange.wal;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.channels.FileChannel;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.List;
import java.util.zip.CRC32C;

/**
 * Reads WAL segments sequentially and validates every record (magic/version/shard/length/CRC).
 *
 * <p>A torn record at the very end of the last segment is reported as
 * {@link WalReadResult#tailTruncated()}; any corruption in the middle of a segment, or in a
 * non-last segment, throws {@link WalCorruptionException}.</p>
 */
public final class WalReader {

    private final Path dir;
    private final int shardId;
    private final int maxPayloadBytes;

    public WalReader(Path dir, int shardId) {
        this(dir, shardId, WalFormat.DEFAULT_MAX_PAYLOAD_BYTES);
    }

    public WalReader(Path dir, int shardId, int maxPayloadBytes) {
        this.dir = dir;
        this.shardId = shardId;
        this.maxPayloadBytes = maxPayloadBytes;
    }

    public WalReadResult readAll() {
        List<Path> segments = WalFiles.segments(dir);
        List<WalRecord> records = new ArrayList<>();
        boolean tailTruncated = false;
        Path truncatedFile = null;
        long validBytes = 0L;

        for (int segmentOrdinal = 0; segmentOrdinal < segments.size(); segmentOrdinal++) {
            Path segment = segments.get(segmentOrdinal);
            boolean lastSegment = segmentOrdinal == segments.size() - 1;
            try (FileChannel channel = FileChannel.open(segment, StandardOpenOption.READ)) {
                long size = channel.size();
                long position = 0L;
                while (position < size) {
                    long remaining = size - position;
                    if (remaining < WalFormat.HEADER_LENGTH) {
                        if (lastSegment) {
                            tailTruncated = true;
                            truncatedFile = segment;
                            validBytes = position;
                            break;
                        }
                        throw corruption(segment, position, "incomplete header in non-last segment");
                    }

                    byte[] headerBytes = new byte[WalFormat.HEADER_LENGTH];
                    readFully(channel, ByteBuffer.wrap(headerBytes), position);
                    ByteBuffer header = ByteBuffer.wrap(headerBytes).order(ByteOrder.LITTLE_ENDIAN);
                    int magic = header.getInt();
                    short version = header.getShort();
                    int recordShardId = header.getInt();
                    long sequence = header.getLong();
                    short eventType = header.getShort();
                    int payloadLength = header.getInt();

                    if (magic != WalFormat.MAGIC
                            || version != WalFormat.FORMAT_VERSION
                            || recordShardId != shardId) {
                        if (lastSegment && isZeroTail(channel, position, size)) {
                            tailTruncated = true;
                            truncatedFile = segment;
                            validBytes = position;
                            break;
                        }
                        throw corruption(segment, position, "invalid record header");
                    }
                    if (sequence <= 0L || eventType <= 0
                            || payloadLength < 0 || payloadLength > maxPayloadBytes) {
                        throw corruption(segment, position, "invalid record fields");
                    }

                    long recordEnd = position + WalFormat.RECORD_OVERHEAD + payloadLength;
                    if (recordEnd > size) {
                        if (lastSegment) {
                            tailTruncated = true;
                            truncatedFile = segment;
                            validBytes = position;
                            break;
                        }
                        throw corruption(segment, position, "record crosses segment end");
                    }

                    byte[] payload = new byte[payloadLength];
                    readFully(channel, ByteBuffer.wrap(payload), position + WalFormat.HEADER_LENGTH);
                    byte[] crcBytes = new byte[WalFormat.CRC_LENGTH];
                    readFully(
                            channel,
                            ByteBuffer.wrap(crcBytes),
                            position + WalFormat.HEADER_LENGTH + payloadLength);
                    int storedCrc = ByteBuffer.wrap(crcBytes).order(ByteOrder.LITTLE_ENDIAN).getInt();

                    CRC32C crc32c = new CRC32C();
                    crc32c.update(headerBytes, 0, headerBytes.length);
                    crc32c.update(payload, 0, payload.length);
                    if ((int) crc32c.getValue() != storedCrc) {
                        if (lastSegment && recordEnd == size) {
                            tailTruncated = true;
                            truncatedFile = segment;
                            validBytes = position;
                            break;
                        }
                        throw corruption(segment, position, "CRC mismatch");
                    }

                    records.add(new WalRecord(sequence, eventType, payload));
                    position = recordEnd;
                    validBytes = position;
                }
            } catch (IOException e) {
                throw new UncheckedIOException("failed to read WAL segment: " + segment, e);
            }
            if (tailTruncated) {
                break;
            }
        }
        return new WalReadResult(records, tailTruncated, truncatedFile, validBytes, segments.size());
    }

    private static void readFully(FileChannel channel, ByteBuffer buffer, long position) throws IOException {
        long offset = position;
        while (buffer.hasRemaining()) {
            int read = channel.read(buffer, offset);
            if (read < 0) {
                throw new IOException("unexpected end of file at " + offset);
            }
            offset += read;
        }
    }

    private static boolean isZeroTail(FileChannel channel, long position, long size) {
        try {
            long remaining = size - position;
            if (remaining > 64 * 1024) {
                return false;
            }
            ByteBuffer buffer = ByteBuffer.allocate((int) remaining);
            readFully(channel, buffer, position);
            for (byte value : buffer.array()) {
                if (value != 0) {
                    return false;
                }
            }
            return true;
        } catch (IOException e) {
            return false;
        }
    }

    private static WalCorruptionException corruption(Path segment, long position, String reason) {
        return new WalCorruptionException(
                "WAL corruption: segment=" + segment + " position=" + position + " reason=" + reason);
    }
}