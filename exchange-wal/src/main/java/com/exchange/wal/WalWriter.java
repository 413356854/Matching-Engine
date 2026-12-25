package com.exchange.wal;

import com.exchange.wal.metrics.QueueMetrics;
import com.exchange.wal.metrics.QueueMetricsRegistry;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.channels.FileChannel;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.List;
import java.util.zip.CRC32C;

/**
 * Single-writer WAL append log with fixed-size segments and group commit.
 * Not thread-safe; a shard must have exactly one writer thread.
 */
public final class WalWriter implements AutoCloseable, QueueMetrics {

    private final Path dir;
    private final int shardId;
    private final WalConfig config;
    private final String metricName;
    private final CRC32C crc32c = new CRC32C();
    private final byte[] headerBytes = new byte[WalFormat.HEADER_LENGTH];
    private final ByteBuffer headerBuffer = ByteBuffer.wrap(headerBytes).order(ByteOrder.LITTLE_ENDIAN);
    private final byte[] crcBytes = new byte[WalFormat.CRC_LENGTH];
    private final ByteBuffer crcBuffer = ByteBuffer.wrap(crcBytes).order(ByteOrder.LITTLE_ENDIAN);

    private FileChannel channel;
    private int segmentIndex;
    private long segmentPosition;
    private long lastAppendedSequence;
    private long committedSequence;
    private volatile long pendingRecords;
    private long pendingBytes;
    private long firstPendingNanos;
    private long lastForceDurationNanos;
    private long forceCount = 0L;
    private boolean closed;

    public WalWriter(Path dir, int shardId, WalConfig config) {
        if (shardId < 0) {
            throw new IllegalArgumentException("shardId must be >= 0");
        }
        this.dir = dir;
        this.shardId = shardId;
        this.config = config;
        this.metricName = "wal-" + shardId;
        WalFiles.ensureDirectory(dir);
        List<Path> segments = WalFiles.segments(dir);
        if (segments.isEmpty()) {
            segmentIndex = 0;
            openSegment(false);
        } else {
            Path last = segments.get(segments.size() - 1);
            int lastIndex = WalFiles.segmentIndex(last);
            long size = WalFiles.size(last);
            if (size >= config.segmentBytes()) {
                segmentIndex = lastIndex + 1;
                openSegment(false);
            } else {
                segmentIndex = lastIndex;
                segmentPosition = size;
                try {
                    channel = FileChannel.open(last, StandardOpenOption.WRITE);
                channel.position(size);
                } catch (IOException e) {
                    throw new UncheckedIOException("failed to open WAL segment: " + last, e);
                }
            }
        }
        QueueMetricsRegistry.register(this);
    }

    private void openSegment(boolean truncateExisting) {
        Path file = WalFiles.segmentPath(dir, segmentIndex);
        try {
            if (truncateExisting) {
                channel = FileChannel.open(
                        file,
                        StandardOpenOption.CREATE,
                        StandardOpenOption.WRITE,
                        StandardOpenOption.TRUNCATE_EXISTING);
            } else if (segmentPosition == 0L
                    && java.nio.file.Files.exists(file)
                    && WalFiles.size(file) == 0L) {
                channel = FileChannel.open(
                        file,
                        StandardOpenOption.WRITE,
                        StandardOpenOption.TRUNCATE_EXISTING);
            } else {
                channel = FileChannel.open(
                        file,
                        StandardOpenOption.CREATE_NEW,
                        StandardOpenOption.WRITE);
            }
        } catch (IOException e) {
            throw new UncheckedIOException("failed to open WAL segment: " + file, e);
        }
    }

    /**
     * Appends a record. The record becomes durable only after {@link #commit()} returns;
     * the method may trigger a group commit automatically.
     *
     * @return the position right after the appended record in the current segment
     */
    public long append(long sequence, int eventType, byte[] payload) {
        ensureOpen();
        if (sequence <= 0L) {
            throw new IllegalArgumentException("sequence must be > 0");
        }
        if (eventType <= 0) {
            throw new IllegalArgumentException("eventType must be > 0");
        }
        if (payload == null || payload.length > config.maxPayloadBytes()) {
            throw new IllegalArgumentException("invalid payload length");
        }
        int recordLength = WalFormat.RECORD_OVERHEAD + payload.length;
        if (recordLength > config.segmentBytes()) {
            throw new IllegalArgumentException("record larger than segment: " + recordLength);
        }
        if (segmentPosition > 0L && segmentPosition + recordLength > config.segmentBytes()) {
            rollSegment();
        }

        headerBuffer.clear();
        headerBuffer
                .putInt(WalFormat.MAGIC)
                .putShort(WalFormat.FORMAT_VERSION)
                .putInt(shardId)
                .putLong(sequence)
                .putShort((short) eventType)
                .putInt(payload.length)
                .flip();
        crc32c.reset();
        crc32c.update(headerBytes, 0, WalFormat.HEADER_LENGTH);
        crc32c.update(payload, 0, payload.length);
        crcBuffer.clear();
        crcBuffer.putInt((int) crc32c.getValue()).flip();

        try {
            writeFully(headerBuffer);
            writeFully(ByteBuffer.wrap(payload));
            writeFully(crcBuffer);
        } catch (IOException e) {
            throw new UncheckedIOException("failed to append WAL record", e);
        }
        segmentPosition += recordLength;
        lastAppendedSequence = sequence;
        pendingRecords++;
        pendingBytes += recordLength;
        if (firstPendingNanos == 0L) {
            firstPendingNanos = System.nanoTime();
        }
        maybeGroupCommit();
        return segmentPosition;
    }

    private void maybeGroupCommit() {
        if (pendingRecords >= config.batchRecords()) {
            commit();
            return;
        }
        if (config.maxGroupWaitMicros() > 0L) {
            long elapsed = System.nanoTime() - firstPendingNanos;
            if (elapsed >= config.maxGroupWaitMicros() * 1_000L) {
                commit();
            }
        }
    }

    /** Forces all pending records. Idempotent when nothing is pending. */
    public void commit() {
        ensureOpen();
        if (pendingRecords == 0L) {
            return;
        }
        long start = System.nanoTime();
        try {
            channel.force(false);
        } catch (IOException e) {
            throw new UncheckedIOException("failed to force WAL segment", e);
        }
        long elapsed = System.nanoTime() - start;
        lastForceDurationNanos = elapsed;
        forceCount++;
        committedSequence = lastAppendedSequence;
        pendingRecords = 0L;
        pendingBytes = 0L;
        firstPendingNanos = 0L;
    }

    private void rollSegment() {
        commit();
        try {
            channel.close();
        } catch (IOException e) {
            throw new UncheckedIOException("failed to close WAL segment", e);
        }
        segmentIndex++;
        segmentPosition = 0L;
        openSegment(true);
    }

    private void writeFully(ByteBuffer buffer) throws IOException {
        while (buffer.hasRemaining()) {
            channel.write(buffer);
        }
    }

    private void ensureOpen() {
        if (closed) {
            throw new IllegalStateException("WAL writer is closed");
        }
    }

    @Override
    public void close() {
        if (closed) {
            return;
        }
        commit();
        try {
            channel.close();
        } catch (IOException e) {
            throw new UncheckedIOException("failed to close WAL segment", e);
        }
        closed = true;
        QueueMetricsRegistry.unregister(metricName);
    }

    public Path dir() {
        return dir;
    }

    public int shardId() {
        return shardId;
    }

    public int segmentIndex() {
        return segmentIndex;
    }

    public long committedSequence() {
        return committedSequence;
    }

    public long pendingRecords() {
        return pendingRecords;
    }

    @Override
    public String name() {
        return metricName;
    }

    @Override
    public long size() {
        return pendingRecords;
    }

    @Override
    public int capacity() {
        return config.batchRecords();
    }

    public long lastForceDurationNanos() {
        return lastForceDurationNanos;
    }

    public long forceCount() {
        return forceCount;
    }
}
