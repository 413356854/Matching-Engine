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
import java.util.function.Consumer;
import java.util.zip.CRC32C;

/**
 * 读取队列消息 WAL（{@code order-<slot>-wal-<from>-<to>.bin} / account 同构）。
 *
 * <p>文件由 {@link MessageWalWriter} 写入的批次帧组成：外层沿用 {@link WalFormat} 帧
 * （header 24 字节 + payload + crc32c 4 字节），header.eventType 为
 * {@link MessageWalWriter#EVENT_BATCH}，payload 为 {@link MessageWalBatchCodec} 编码的
 * {@link WalBatchRecord}。读取时校验外层 CRC、批次 magic/version/flags、批次 {@code sequence}
 * 与外层 sequence 一致、{@code recordCount/records} 一致、{@code slotSource} 与本 Slot
 * 一致、{@code typeSource} 与该 WAL kind 匹配。</p>
 *
 * <p>读取结果同时提供两种视图：</p>
 * <ul>
 *   <li>{@link WalReadResult#batches()}：原样保留批次元信息；</li>
 *   <li>{@link WalReadResult#records()}：按批内顺序展开为逐条 {@link WalRecord}（批内
 *       记录共享该批次的 {@code sequence}，不再逐条分配序列号），供按逐条语义应用状态的
 *       调用方与旧读取方使用。</li>
 * </ul>
 *
 * <p>只读兼容旧文件中的单条帧（eventType={@link MessageWalWriter#EVENT_MESSAGE}）：包装成
 * 只含一条记录的批次，{@code typeSource=LEGACY_MESSAGE}、批次 {@code sequence} 即该记录序号。
 * 写入端始终写新的批次帧。</p>
 *
 * <p>文件按 from 升序读取；只要非最后一个文件出现损坏就 fail-fast，最后一个文件的残尾
 * 以 {@link WalReadResult#tailTruncated()} 返回。</p>
 */
public final class MessageWalReader {

    /**
     * 带帧边界的批次消费回调。{@code startOffset} 是该批次帧的起始字节，
     * {@code endOffset} 是包含外层 CRC 的帧结束字节（不含）。
     */
    @FunctionalInterface
    public interface BatchPositionConsumer {
        void accept(WalBatchRecord batch, long startOffset, long endOffset);
    }

    private final Path root;
    private final MessageWalKind kind;
    private final int slot;
    private final int maxPayloadBytes;

    public MessageWalReader(
            Path root, MessageWalKind kind, int slot, int maxPayloadBytes) {
        this.root = root;
        this.kind = kind;
        this.slot = slot;
        this.maxPayloadBytes = maxPayloadBytes;
    }

    public MessageWalReader(Path root, MessageWalKind kind, int slot) {
        this(root, kind, slot, WalFormat.DEFAULT_MAX_PAYLOAD_BYTES);
    }

    /** 读取某 Slot 目录下的全部 WAL 文件。 */
    public WalReadResult readAll() {
        List<MessageWalFiles.FileRange> ranges = MessageWalFiles.files(root, kind, slot);
        List<WalRecord> records = new ArrayList<>();
        List<WalBatchRecord> batches = new ArrayList<>();
        boolean tailTruncated = false;
        Path truncatedFile = null;
        long validBytes = 0L;
        for (int ordinal = 0; ordinal < ranges.size(); ordinal++) {
            Path file = ranges.get(ordinal).path();
            boolean lastFile = ordinal == ranges.size() - 1;
            FileScan scan = scan(file, lastFile);
            batches.addAll(scan.batches);
            addFlattened(records, scan.batches);
            if (scan.tailTruncated) {
                tailTruncated = true;
                truncatedFile = file;
                validBytes = scan.validBytes;
                break;
            }
            validBytes = scan.validBytes;
        }
        return new WalReadResult(
                records, tailTruncated, truncatedFile, validBytes, ranges.size(), batches);
    }

    /** 读取单个 WAL 文件（允许残尾）。 */
    public WalReadResult readFile(Path file) {
        MessageWalFiles.rangeOf(file, kind, slot);
        FileScan scan = scan(file, true);
        List<WalRecord> records = new ArrayList<>();
        addFlattened(records, scan.batches);
        return new WalReadResult(
                records, scan.tailTruncated, scan.tailTruncated ? file : null,
                scan.validBytes, 1, scan.batches);
    }

    /** 单文件流式扫描结果。 */
    public record ScanResult(long nextOffset, boolean tailTruncated) {

        public ScanResult {
            if (nextOffset < 0L) {
                throw new IllegalArgumentException("nextOffset must be >= 0: " + nextOffset);
            }
        }
    }

    /**
     * 从 {@code startOffset} 开始顺序扫描单个 WAL 文件，按批次交给 {@code consumer}。
     *
     * <p>仅当 {@code lastFile} 为 true 时允许文件尾部存在不完整批次帧：扫描停在残缺帧
     * 起始位置，{@link ScanResult#nextOffset()} 即为该位置，等待写入方补齐后可从该偏移
     * 继续读取。批次元信息不合法/CRC 不匹配时抛出 {@link WalCorruptionException}。</p>
     */
    public ScanResult scanBatchesFrom(
            Path file, long startOffset, boolean lastFile,
            Consumer<WalBatchRecord> consumer) {
        if (consumer == null) {
            throw new IllegalArgumentException("consumer must not be null");
        }
        return scanBatchesWithOffsets(
                file, startOffset, lastFile,
                (batch, start, end) -> consumer.accept(batch));
    }

    /**
     * 与 {@link #scanBatchesFrom(Path, long, boolean, Consumer)} 相同，但额外把每个完整批次
     * 帧的起止字节偏移交给回调。启动恢复可据此在第一个断号帧前截断，而无需保留残缺帧。
     */
    public ScanResult scanBatchesWithOffsets(
            Path file, long startOffset, boolean lastFile,
            BatchPositionConsumer consumer) {
        if (startOffset < 0L) {
            throw new IllegalArgumentException("startOffset must be >= 0: " + startOffset);
        }
        if (consumer == null) {
            throw new IllegalArgumentException("consumer must not be null");
        }
        MessageWalFiles.rangeOf(file, kind, slot);
        return scanFile(file, startOffset, lastFile, consumer);
    }

    /**
     * 从 {@code startOffset} 开始顺序扫描单个 WAL 文件，把批次展开后的每条记录流式交给
     * {@code consumer}（不累积整文件记录列表）。语义与 {@link #scanBatchesFrom} 相同。
     */
    public ScanResult scanFileFrom(
            Path file, long startOffset, boolean lastFile, Consumer<WalRecord> consumer) {
        if (startOffset < 0L) {
            throw new IllegalArgumentException("startOffset must be >= 0: " + startOffset);
        }
        if (consumer == null) {
            throw new IllegalArgumentException("consumer must not be null");
        }
        MessageWalFiles.rangeOf(file, kind, slot);
        return scanFile(file, startOffset, lastFile, (batch, start, end) -> {
            for (byte[] payload : batch.records()) {
                consumer.accept(new WalRecord(
                        batch.sequence(), MessageWalWriter.EVENT_MESSAGE, payload));
            }
        });
    }

    private ScanResult scanFile(
            Path file, long startOffset, boolean lastFile,
            BatchPositionConsumer consumer) {
        long nextOffset = startOffset;
        try (FileChannel channel = FileChannel.open(file, StandardOpenOption.READ)) {
            long size = channel.size();
            if (startOffset > size) {
                throw corruption(
                        file, startOffset, "start offset beyond file size " + size);
            }
            long position = startOffset;
            while (position < size) {
                long remaining = size - position;
                if (remaining < WalFormat.HEADER_LENGTH) {
                    if (lastFile) {
                        return new ScanResult(position, true);
                    }
                    throw corruption(file, position, "incomplete header in non-last file");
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
                        || recordShardId != slot) {
                    if (lastFile && isZeroTail(channel, position, size)) {
                        return new ScanResult(position, true);
                    }
                    throw corruption(file, position, "invalid record header");
                }
                if (sequence <= 0L
                        || (eventType != MessageWalWriter.EVENT_BATCH
                                && eventType != MessageWalWriter.EVENT_MESSAGE)
                        || payloadLength < 0 || payloadLength > maxPayloadBytes) {
                    throw corruption(file, position, "invalid record fields");
                }
                long recordEnd = position + WalFormat.RECORD_OVERHEAD + payloadLength;
                if (recordEnd > size) {
                    if (lastFile) {
                        return new ScanResult(position, true);
                    }
                    throw corruption(file, position, "record crosses file end");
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
                    if (lastFile && recordEnd == size) {
                        return new ScanResult(position, true);
                    }
                    throw corruption(file, position, "CRC mismatch");
                }
                WalBatchRecord batch = decodeBatch(file, position, sequence, eventType, payload);
                consumer.accept(batch, position, recordEnd);
                position = recordEnd;
                nextOffset = position;
            }
        } catch (IOException e) {
            throw new UncheckedIOException("failed to read message WAL file: " + file, e);
        }
        return new ScanResult(nextOffset, false);
    }

    private WalBatchRecord decodeBatch(
            Path file, long position, long sequence, short eventType, byte[] payload) {
        if (eventType == MessageWalWriter.EVENT_MESSAGE) {
            // 旧单条帧只读兼容：包装为单记录批次（不改变 payload 与序列号）。
            return WalBatchRecord.single(sequence, slot, payload);
        }
        WalBatchRecord batch;
        try {
            batch = MessageWalBatchCodec.decode(payload);
        } catch (IllegalArgumentException e) {
            throw corruption(file, position, "invalid batch payload: " + e.getMessage());
        }
        if (batch.sequence() != sequence) {
            throw corruption(
                    file, position,
                    "batch sequence mismatch: header.sequence=" + sequence
                            + " batch.sequence=" + batch.sequence());
        }
        if (batch.slotSource() != slot) {
            throw corruption(
                    file, position,
                    "batch slotSource mismatch: expected=" + slot
                            + " actual=" + batch.slotSource());
        }
        if (!batch.typeSource().supports(kind)) {
            throw corruption(
                    file, position,
                    "batch typeSource " + batch.typeSource()
                            + " is not valid for WAL kind " + kind);
        }
        return batch;
    }

    private FileScan scan(Path file, boolean lastFile) {
        List<WalBatchRecord> batches = new ArrayList<>();
        ScanResult result = scanFile(
                file, 0L, lastFile, (batch, start, end) -> batches.add(batch));
        return new FileScan(batches, result.tailTruncated(), result.nextOffset());
    }

    private static void addFlattened(
            List<WalRecord> target, List<WalBatchRecord> batches) {
        for (WalBatchRecord batch : batches) {
            target.addAll(batch.flattenedRecords());
        }
    }

    private record FileScan(List<WalBatchRecord> batches, boolean tailTruncated, long validBytes) {
    }

    private static void readFully(FileChannel channel, ByteBuffer buffer, long position)
            throws IOException {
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

    private static WalCorruptionException corruption(Path file, long position, String reason) {
        return new WalCorruptionException(
                "message WAL corruption: file=" + file + " position=" + position + " reason=" + reason);
    }
}
