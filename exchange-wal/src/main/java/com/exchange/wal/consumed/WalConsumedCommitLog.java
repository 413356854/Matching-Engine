package com.exchange.wal.consumed;

import com.exchange.wal.WalCorruptionException;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.List;
import java.util.zip.CRC32C;

/**
 * 单一全局提交日志 {@code <walRoot>/consumed.commit} 的读写与尾部修复。
 *
 * <p>一个文件、一个追加写入者。每条记录是一个完整全局快照帧：</p>
 * <pre>
 * frameLength:int | WalConsumedCommitCodec payload | frameCrc32c:int
 * </pre>
 * <p>{@code frameLength}/{@code frameCrc} 使用大端，帧 CRC 覆盖 4 字节长度和完整 payload。
 * 恢复只接受从文件头开始连续完整的帧；最后一个不完整/校验失败的尾帧被截断。payload 内还有
 * 自身 CRC，用于发现已完整写入但内容非法的记录。提交序号由 tracker 保证严格递增。</p>
 */
public final class WalConsumedCommitLog {

    public static final String FILE_NAME = "consumed.commit";
    public static final int LENGTH_PREFIX_BYTES = Integer.BYTES;
    public static final int FRAME_CRC_BYTES = Integer.BYTES;
    /** 防御性上限：正常拓扑只有几十条通道 + 每 Account Slot 一组 applied。 */
    public static final int MAX_FRAME_BYTES = 64 * 1024 * 1024;

    private WalConsumedCommitLog() {
    }

    public static Path path(Path walRoot) {
        if (walRoot == null) {
            throw new IllegalArgumentException("walRoot must not be null");
        }
        return walRoot.resolve(FILE_NAME);
    }

    /**
     * 扫描日志。遇到尾部不完整/CRC 失败的帧时停止，并返回已确认有效字节数；中间出现
     * commitSeq 不递增或 CRC 正确但 payload 非法，抛 {@link WalCorruptionException}。
     */
    public static ScanResult scan(Path walRoot) {
        Path file = path(walRoot);
        if (!Files.exists(file)) {
            return new ScanResult(List.of(), 0L, false, 0L);
        }
        List<WalConsumedCommit> records = new ArrayList<>();
        long validBytes = 0L;
        boolean truncatedTail = false;
        long previousSeq = 0L;
        try (FileChannel channel = FileChannel.open(file, StandardOpenOption.READ)) {
            long size = channel.size();
            long position = 0L;
            ByteBuffer lengthBuffer = ByteBuffer.allocate(LENGTH_PREFIX_BYTES)
                    .order(ByteOrder.BIG_ENDIAN);
            while (position < size) {
                if (size - position < LENGTH_PREFIX_BYTES + FRAME_CRC_BYTES) {
                    truncatedTail = true;
                    break;
                }
                lengthBuffer.clear();
                readFully(channel, lengthBuffer, position);
                lengthBuffer.flip();
                int frameLength = lengthBuffer.getInt();
                if (frameLength < WalConsumedCommitCodec.HEADER_LENGTH
                        + WalConsumedCommitCodec.CRC_LENGTH
                        || frameLength > MAX_FRAME_BYTES) {
                    truncatedTail = true;
                    break;
                }
                long frameEnd = position + LENGTH_PREFIX_BYTES + frameLength
                        + FRAME_CRC_BYTES;
                if (frameEnd > size || frameEnd < position) {
                    truncatedTail = true;
                    break;
                }
                byte[] lengthBytes = new byte[LENGTH_PREFIX_BYTES];
                lengthBuffer.flip();
                lengthBuffer.get(lengthBytes);
                ByteBuffer frame = ByteBuffer.allocate(frameLength + FRAME_CRC_BYTES)
                        .order(ByteOrder.BIG_ENDIAN);
                readFully(channel, frame, position + LENGTH_PREFIX_BYTES);
                frame.flip();
                byte[] payload = new byte[frameLength];
                frame.get(payload);
                int storedFrameCrc = frame.getInt();
                CRC32C frameCrc = new CRC32C();
                frameCrc.update(lengthBytes, 0, lengthBytes.length);
                frameCrc.update(payload, 0, payload.length);
                if ((int) frameCrc.getValue() != storedFrameCrc) {
                    if (frameEnd < size) {
                        throw new WalCorruptionException(
                                "WAL consumed commit frame CRC mismatch before log tail: file="
                                        + file + " offset=" + position);
                    }
                    truncatedTail = true;
                    break;
                }
                WalConsumedCommit commit;
                try {
                    commit = WalConsumedCommitCodec.decode(payload);
                } catch (IllegalArgumentException e) {
                    throw new WalCorruptionException(
                            "WAL consumed commit record invalid: file=" + file
                                    + " offset=" + position + " reason=" + e.getMessage(), e);
                }
                if (commit.commitSeq() <= previousSeq) {
                    throw new WalCorruptionException(
                            "WAL consumed commit sequence not increasing: file=" + file
                                    + " offset=" + position + " previous=" + previousSeq
                                    + " actual=" + commit.commitSeq());
                }
                records.add(commit);
                previousSeq = commit.commitSeq();
                position = frameEnd;
                validBytes = position;
            }
            return new ScanResult(List.copyOf(records), validBytes, truncatedTail, size);
        } catch (IOException e) {
            throw new UncheckedIOException(
                    "failed to read WAL consumed commit log: " + file, e);
        }
    }

    /** 只读取得最后一条完整记录；不存在或只有损坏尾帧时返回 null（不改文件）。 */
    public static WalConsumedCommit last(Path walRoot) {
        ScanResult result = scan(walRoot);
        return result.records().isEmpty()
                ? null : result.records().get(result.records().size() - 1);
    }

    /**
     * 启动恢复：读取最后一条完整记录，并把文件截到最后有效帧末尾，丢弃未写完的尾帧。
     * 不存在文件时返回 null。
     */
    public static WalConsumedCommit loadLastAndRepair(Path walRoot) {
        Path file = path(walRoot);
        if (!Files.exists(file)) {
            return null;
        }
        ScanResult result = scan(walRoot);
        if (result.tailTruncated() || result.validBytes() < result.fileSize()) {
            truncate(file, result.validBytes());
        }
        return result.records().isEmpty()
                ? null : result.records().get(result.records().size() - 1);
    }

    /**
     * 追加一条完整快照帧并 force。调用者必须保证全局单写入者和 commitSeq 递增。
     */
    public static void append(Path walRoot, WalConsumedCommit commit) {
        try (Appender appender = new Appender(walRoot)) {
            appender.append(commit);
        }
    }

    /**
     * 复用同一个 {@link FileChannel} 的追加器：{@link #append(WalConsumedCommit)} 立即把
     * 完整快照帧写入 channel（不等待 force），{@link #force()} 单独执行 {@code force(false)}，
     * 由调用方按事件阈值/时间窗合并触发，与 WAL writer 的 append / force 分工一致。
     * 实例由单写入者（tracker 线程）串行使用，方法用 synchronized 保证跨线程可见性。
     */
    public static final class Appender implements AutoCloseable {
        private final Path file;
        private FileChannel channel;
        private long position;
        private boolean dirty;

        public Appender(Path walRoot) {
            if (walRoot == null) {
                throw new IllegalArgumentException("walRoot must not be null");
            }
            this.file = path(walRoot);
            try {
                if (file.getParent() != null) {
                    Files.createDirectories(file.getParent());
                }
                this.channel = FileChannel.open(
                        file, StandardOpenOption.CREATE, StandardOpenOption.WRITE);
                this.position = channel.size();
            } catch (IOException e) {
                throw new UncheckedIOException(
                        "failed to open WAL consumed commit log: " + file, e);
            }
        }

        /** 追加一条完整快照帧（只 write，不 force）。 */
        public synchronized void append(WalConsumedCommit commit) {
            if (channel == null) {
                throw new IllegalStateException("WAL consumed commit appender is closed");
            }
            Frame frame = encodeFrame(commit);
            long start = position;
            try {
                channel.position(start);
                writeFully(channel, frame.length());
                writeFully(channel, ByteBuffer.wrap(frame.payload()));
                writeFully(channel, frame.crc());
                position = start + frame.frameBytes();
                dirty = true;
            } catch (IOException e) {
                // 保持日志尾部仍是上一条完整帧，避免下次追加落在半帧之后。
                try {
                    channel.truncate(start);
                    channel.position(start);
                } catch (IOException ignored) {
                    // 保留原始异常。
                }
                throw new UncheckedIOException(
                        "failed to append WAL consumed commit log: " + file, e);
            }
        }

        /** 把已 append 的快照帧强制落盘（{@code force(false)}）；没有新写入时不执行。 */
        public synchronized boolean force() {
            if (channel == null) {
                throw new IllegalStateException("WAL consumed commit appender is closed");
            }
            if (!dirty) {
                return false;
            }
            try {
                channel.force(false);
                dirty = false;
                return true;
            } catch (IOException e) {
                throw new UncheckedIOException(
                        "failed to force WAL consumed commit log: " + file, e);
            }
        }

        @Override
        public synchronized void close() {
            FileChannel current = channel;
            if (current == null) {
                return;
            }
            try {
                if (dirty) {
                    current.force(false);
                    dirty = false;
                }
                current.close();
            } catch (IOException e) {
                try {
                    current.close();
                } catch (IOException ignored) {
                    // 保留原始异常。
                }
                throw new UncheckedIOException(
                        "failed to close WAL consumed commit log: " + file, e);
            } finally {
                channel = null;
            }
        }
    }

    private static Frame encodeFrame(WalConsumedCommit commit) {
        if (commit == null) {
            throw new IllegalArgumentException("commit must not be null");
        }
        byte[] payload = WalConsumedCommitCodec.encode(commit);
        if (payload.length > MAX_FRAME_BYTES) {
            throw new IllegalArgumentException(
                    "WAL consumed commit payload too large: " + payload.length);
        }
        ByteBuffer length = ByteBuffer.allocate(LENGTH_PREFIX_BYTES)
                .order(ByteOrder.BIG_ENDIAN)
                .putInt(payload.length)
                .flip();
        ByteBuffer crcBuffer = ByteBuffer.allocate(FRAME_CRC_BYTES)
                .order(ByteOrder.BIG_ENDIAN);
        CRC32C crc = new CRC32C();
        crc.update(length.array(), 0, LENGTH_PREFIX_BYTES);
        crc.update(payload, 0, payload.length);
        crcBuffer.putInt((int) crc.getValue()).flip();
        return new Frame(length, payload, crcBuffer,
                LENGTH_PREFIX_BYTES + payload.length + FRAME_CRC_BYTES);
    }

    private record Frame(ByteBuffer length, byte[] payload, ByteBuffer crc, int frameBytes) {
    }

    public static void truncate(Path file, long size) {
        try (FileChannel channel = FileChannel.open(file, StandardOpenOption.WRITE)) {
            channel.truncate(size);
            channel.force(true);
        } catch (IOException e) {
            throw new UncheckedIOException(
                    "failed to truncate WAL consumed commit log: " + file, e);
        }
    }

    private static void readFully(FileChannel channel, ByteBuffer target, long position)
            throws IOException {
        long at = position;
        while (target.hasRemaining()) {
            int read = channel.read(target, at);
            if (read < 0) {
                throw new IOException("unexpected end of WAL consumed commit log");
            }
            at += read;
        }
    }

    private static void writeFully(FileChannel channel, ByteBuffer source) throws IOException {
        while (source.hasRemaining()) {
            channel.write(source);
        }
    }

    /**
     * @param records       已确认完整的提交记录
     * @param validBytes    最后完整帧末尾的字节位置
     * @param tailTruncated 是否发现不完整/坏帧尾部
     * @param fileSize      扫描时文件长度
     */
    public record ScanResult(
            List<WalConsumedCommit> records,
            long validBytes,
            boolean tailTruncated,
            long fileSize) {

        public ScanResult {
            records = List.copyOf(records);
            if (validBytes < 0L || fileSize < 0L) {
                throw new IllegalArgumentException("invalid WAL consumed commit scan result");
            }
        }
    }
}
