package com.exchange.wal;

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
 * 单 Slot 的队列消息 WAL 写入器（单写线程）。
 *
 * <p>序列号按批次记录分配：每个 {@link WalBatchRecord} 只有一个 {@code sequence}，批次内
 * 的业务消息不单独分配序列号。文件按批次记录数滚动：每个文件固定容纳
 * {@code batchRecordsPerFile} 个批次记录（默认 1000），文件名携带该文件覆盖的批次序列号
 * 区间：</p>
 * <pre>
 *   &lt;root&gt;/order/0/order-0-wal-1-1000.bin
 *   &lt;root&gt;/order/0/order-0-wal-1001-2000.bin
 *   &lt;root&gt;/account/0/account-0-wal-1-1000.bin
 * </pre>
 *
 * <p><b>批次记录格式（当前写入格式）：</b>WAL 文件由批次帧组成，一个批次帧写入一个
 * {@link WalBatchRecord}：</p>
 * <pre>
 *   frame := header(24) + batchPayload + crc32c(4)
 *   header := magic:int("WAL1") | version:short(1) | shardId:int(slot) | sequence:long
 *             | eventType:short(2=EVENT_BATCH) | payloadLength:int
 *   batchPayload := {@link MessageWalBatchCodec} 编码的
 *                   { typeSource, slotSource, sequence, recordCount, records }
 * </pre>
 * <p>header.sequence 就是批次序列号（不是批内第一条记录的序号）。</p>
 *
 * <p>为兼容旧调用与单条测试/工具，仍提供 {@link #append(long, byte[])}：它写入一条
 * {@code typeSource=LEGACY_MESSAGE} 的单记录批次帧（文件格式仍是批次帧，不再写旧的
 * {@code EVENT_MESSAGE} 单条帧）。读取端仍兼容旧单条帧，见 {@link MessageWalReader}。</p>
 *
 * <p>启动时由 {@link MessageWalStartupRecovery} 只加载并校验该 Slot 最后一个文件，再从其
 * 有效前缀续写：批次 sequence 必须从文件名的 {@code from} 起严格 {@code +1}，断号时原文件
 * 先备份为同目录 {@code .bak} 再截断到断号前；同号重复批次内容一致则忽略，不一致则抛出
 * {@link WalCorruptionException} 启动失败。最后文件为空时按文件名的 from 回退到
 * {@code from - 1}；写满 {@code batchRecordsPerFile} 个逻辑批次记录后自动滚动到下一个区间。</p>
 *
 * <p>每个 WAL 文件由唯一的 Slot writer 线程访问：该线程从 Ring 取出批次后调用
 * {@link #appendBatch(WalBatchRecord)}，并按待提交的业务消息条数（{@link #pendingRecords()}，
 * 一个批次内的记录数累加）达到配置的 force 批记录数（默认 {@link #FORCE_BATCH_RECORDS} 条）
 * 或首条待提交记录等待达到配置间隔时通过 {@link #forceIfDue(long)} 执行 flush +
 * {@code force(false)}。{@link #recordsInFile()} 与 {@link #batchRecordsPerFile()} 计量的是
 * 文件内的<b>批次记录</b>数（1000/文件）。</p>
 */
public final class MessageWalWriter implements AutoCloseable {

    /** 旧单条消息 WAL 帧的 eventType；新写入不再产生该帧，仅读取兼容/批次展开记录使用。 */
    public static final short EVENT_MESSAGE = 1;
    /** 批次记录帧 eventType：payload 为 {@link MessageWalBatchCodec} 编码的批次记录。 */
    public static final short EVENT_BATCH = 2;

    /** 单个 WAL 文件触发 force 的待提交业务消息数默认阈值。 */
    public static final int FORCE_BATCH_RECORDS = 1024;

    /** 批量写缓冲：一次 flush 合并多条记录为一次 FileChannel.write。 */
    private static final int WRITE_BUFFER_BYTES = 64 * 1024;

    private final Path root;
    private final MessageWalKind kind;
    private final int slot;
    private final int batchRecordsPerFile;
    private final int maxPayloadBytes;
    private final int forceBatchRecords;
    private final Path dir;
    /** 启动时对最后一份文件做连续性校验/最小修正的结果。 */
    private final MessageWalStartupRecovery.Result startupRecovery;
    private final CRC32C crc32c = new CRC32C();
    private final byte[] headerBytes = new byte[WalFormat.HEADER_LENGTH];
    private final ByteBuffer headerBuffer =
            ByteBuffer.wrap(headerBytes).order(ByteOrder.LITTLE_ENDIAN);
    private final byte[] crcBytes = new byte[WalFormat.CRC_LENGTH];
    private final ByteBuffer crcBuffer = ByteBuffer.wrap(crcBytes).order(ByteOrder.LITTLE_ENDIAN);
    private final ByteBuffer writeBuffer = ByteBuffer.allocate(WRITE_BUFFER_BYTES);
    /** 复用批次编码缓冲：编码→CRC→拷入 writeBuffer/写文件 全部同步完成，返回后可覆盖。 */
    private byte[] encodeBuffer = new byte[WRITE_BUFFER_BYTES];

    private FileChannel channel;
    private long fileFrom;
    private long fileTo;
    /** 最后一个已写入/已读取批次的序列号（批次级序列号）。 */
    private long lastSequence;
    /** 当前文件内已写入的批次记录数（不是批内业务消息条数）。 */
    private long recordsInFile;
    /** 待提交的业务消息条数（按批次内 records.size() 累加，供 force 阈值/监控使用）。 */
    private volatile long pendingRecords;
    private volatile long pendingBatches;
    private long firstPendingNanos;
    private long forceCount;
    private long lastForceDurationNanos;
    private long filePosition;
    private boolean closed;

    public MessageWalWriter(Path root, MessageWalKind kind, int slot) {
        this(root, kind, slot, (int) MessageWalFiles.DEFAULT_BATCH_RECORDS_PER_FILE,
                WalFormat.DEFAULT_MAX_PAYLOAD_BYTES, FORCE_BATCH_RECORDS);
    }

    public MessageWalWriter(Path root, MessageWalKind kind, int slot, int batchRecordsPerFile) {
        this(root, kind, slot, batchRecordsPerFile,
                WalFormat.DEFAULT_MAX_PAYLOAD_BYTES, FORCE_BATCH_RECORDS);
    }

    public MessageWalWriter(
            Path root, MessageWalKind kind, int slot, int batchRecordsPerFile,
            int maxPayloadBytes) {
        this(root, kind, slot, batchRecordsPerFile, maxPayloadBytes, FORCE_BATCH_RECORDS);
    }

    public MessageWalWriter(
            Path root, MessageWalKind kind, int slot, int batchRecordsPerFile,
            int maxPayloadBytes, int forceBatchRecords) {
        if (root == null) {
            throw new IllegalArgumentException("root must not be null");
        }
        if (kind == null) {
            throw new IllegalArgumentException("kind must not be null");
        }
        if (slot < 0) {
            throw new IllegalArgumentException("slot must be >= 0: " + slot);
        }
        if (batchRecordsPerFile < 1) {
            throw new IllegalArgumentException(
                    "batchRecordsPerFile must be >= 1: " + batchRecordsPerFile);
        }
        if (maxPayloadBytes < 1) {
            throw new IllegalArgumentException("maxPayloadBytes must be >= 1: " + maxPayloadBytes);
        }
        if (forceBatchRecords < 1) {
            throw new IllegalArgumentException(
                    "forceBatchRecords must be >= 1: " + forceBatchRecords);
        }
        this.root = root;
        this.kind = kind;
        this.slot = slot;
        this.batchRecordsPerFile = batchRecordsPerFile;
        this.maxPayloadBytes = maxPayloadBytes;
        this.forceBatchRecords = forceBatchRecords;
        this.dir = MessageWalFiles.slotDir(root, kind, slot);
        WalFiles.ensureDirectory(dir);

        List<MessageWalFiles.FileRange> existing = MessageWalFiles.files(root, kind, slot);
        if (existing.isEmpty()) {
            startupRecovery = new MessageWalStartupRecovery.Result(
                    null, List.of(), 0L, false, null, 0L);
            lastSequence = 0L;
            recordsInFile = 0L;
            openNewFile(1L);
            return;
        }
        MessageWalFiles.FileRange last = existing.get(existing.size() - 1);
        startupRecovery = MessageWalStartupRecovery.recoverLastFile(
                root, kind, slot, maxPayloadBytes);
        recordsInFile = startupRecovery.batches().size();
        // 空的最新文件表示“已滚动但尚未写入”，它保留的 from 即为下一个批次序列号；
        // 此时 lastSequence 必须回到 from-1，否则重启后无法按连续批次序列续写。
        lastSequence = startupRecovery.lastSequence();
        fileFrom = last.from();
        fileTo = last.to();
        if (recordsInFile >= batchRecordsPerFile || lastSequence >= fileTo) {
            openNewFile(lastSequence + 1L);
            return;
        }
        try {
            channel = FileChannel.open(last.path(), StandardOpenOption.WRITE);
            long size = WalFiles.size(last.path());
            channel.position(size);
            filePosition = size;
        } catch (IOException e) {
            throw new UncheckedIOException("failed to reopen message WAL file: " + last.path(), e);
        }
    }

    private void openNewFile(long from) {
        if (from < 1L) {
            throw new IllegalArgumentException("invalid WAL file from sequence: " + from);
        }
        fileFrom = from;
        fileTo = from + batchRecordsPerFile - 1L;
        Path file = MessageWalFiles.filePath(root, kind, slot, fileFrom, fileTo);
        try {
            channel = FileChannel.open(
                    file, StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE);
        } catch (IOException e) {
            throw new UncheckedIOException("failed to create message WAL file: " + file, e);
        }
        recordsInFile = 0L;
        filePosition = 0L;
    }

    /**
     * 追加一个批次记录帧。批次序列号必须连续（{@code lastSequence + 1}），{@code slotSource}
     * 与 {@code typeSource} 必须与当前 WAL 匹配。一个批次只占一个 {@code sequence}。
     *
     * @return 当前文件内该批次帧结束位置
     */
    public synchronized long appendBatch(WalBatchRecord batch) {
        return appendBatchLocked(batch);
    }

    /**
     * 便捷入口：按当前 Slot 构造批次（{@code slotSource=slot}）并追加。
     *
     * @param sequence   该批次的 WAL 序列号
     * @param typeSource 批次来源类型
     * @param payloads   批次记录列表（不能为空）
     * @return 当前文件内该批次帧结束位置
     */
    public synchronized long appendBatch(
            long sequence, WalBatchRecord.TypeSource typeSource, List<byte[]> payloads) {
        return appendBatchLocked(
                WalBatchRecord.of(sequence, slot, typeSource, payloads));
    }

    private long appendBatchLocked(WalBatchRecord batch) {
        ensureOpen();
        if (batch == null) {
            throw new IllegalArgumentException("batch must not be null");
        }
        if (batch.slotSource() != slot) {
            throw new IllegalArgumentException(
                    "batch slotSource must equal writer slot: expected=" + slot
                            + " actual=" + batch.slotSource());
        }
        if (!batch.typeSource().supports(kind)) {
            throw new IllegalArgumentException(
                    "batch typeSource " + batch.typeSource()
                            + " is not valid for WAL kind " + kind);
        }
        long expectedSequence = lastSequence + 1L;
        if (batch.sequence() != expectedSequence) {
            throw new IllegalArgumentException(
                    "non-contiguous message WAL sequence: expected " + expectedSequence
                            + " got " + batch.sequence());
        }
        if (recordsInFile >= batchRecordsPerFile) {
            rollFile();
        }
        int payloadLength = MessageWalBatchCodec.encodedLength(batch);
        if (payloadLength > maxPayloadBytes) {
            throw new IllegalArgumentException(
                    "invalid payload length: batch payload=" + payloadLength
                            + " max=" + maxPayloadBytes);
        }
        if (payloadLength > encodeBuffer.length) {
            encodeBuffer = new byte[payloadLength];
        }
        payloadLength = MessageWalBatchCodec.encodeInto(batch, encodeBuffer);
        headerBuffer.clear();
        headerBuffer
                .putInt(WalFormat.MAGIC)
                .putShort(WalFormat.FORMAT_VERSION)
                .putInt(slot)
                .putLong(batch.sequence())
                .putShort(EVENT_BATCH)
                .putInt(payloadLength)
                .flip();
        crc32c.reset();
        crc32c.update(headerBytes, 0, WalFormat.HEADER_LENGTH);
        crc32c.update(encodeBuffer, 0, payloadLength);
        crcBuffer.clear();
        crcBuffer.putInt((int) crc32c.getValue()).flip();
        int recordLength = WalFormat.RECORD_OVERHEAD + payloadLength;
        if (writeBuffer.remaining() < recordLength) {
            flushBuffer();
            if (recordLength > writeBuffer.capacity()) {
                try {
                    writeFully(headerBuffer);
                    writeFully(ByteBuffer.wrap(encodeBuffer, 0, payloadLength));
                    writeFully(crcBuffer);
                } catch (IOException e) {
                    throw new UncheckedIOException("failed to append message WAL batch record", e);
                }
                filePosition += recordLength;
                completeAppend(batch);
                return filePosition;
            }
        }
        writeBuffer.put(headerBytes);
        writeBuffer.put(encodeBuffer, 0, payloadLength);
        writeBuffer.put(crcBytes);
        completeAppend(batch);
        return filePosition + writeBuffer.position();
    }

    private void completeAppend(WalBatchRecord batch) {
        lastSequence = batch.sequence();
        recordsInFile++;
        recordPending(batch.recordCount());
    }

    /**
     * 追加一条单记录批次（便捷/兼容入口）。{@code typeSource=LEGACY_MESSAGE}，文件格式仍为
     * 批次帧；生产链路应调用 {@link #appendBatch(WalBatchRecord)} 携带完整批次元信息。
     * 序列号必须连续（{@code lastSequence + 1}）。
     *
     * @return 当前文件内该记录结束位置
     */
    public synchronized long append(long sequence, byte[] payload) {
        if (payload == null || payload.length > maxPayloadBytes) {
            throw new IllegalArgumentException("invalid payload length");
        }
        return appendBatchLocked(WalBatchRecord.single(sequence, slot, payload));
    }

    private void recordPending(int records) {
        if (records <= 0) {
            return;
        }
        if (pendingRecords == 0L) {
            firstPendingNanos = System.nanoTime();
        }
        pendingRecords += records;
        pendingBatches++;
    }

    /** 把内存写缓冲刷到 FileChannel（不强制 fsync）；{@link #forceIfDue(long)} 与 commit 会调用。 */
    public synchronized void flush() {
        ensureOpen();
        flushBuffer();
    }

    private void flushBuffer() {
        int bytes = writeBuffer.position();
        if (bytes == 0) {
            return;
        }
        writeBuffer.flip();
        try {
            writeFully(writeBuffer);
        } catch (IOException e) {
            throw new UncheckedIOException("failed to flush message WAL buffer", e);
        }
        filePosition += bytes;
        writeBuffer.clear();
    }

    /** 强制落盘当前文件已追加的记录（幂等）。 */
    public synchronized void commit() {
        ensureOpen();
        flushBuffer();
        if (pendingRecords == 0L) {
            return;
        }
        forcePendingLocked();
    }

    /**
     * 若待提交业务消息达到批阈值，或首条待提交记录已等待达到 {@code intervalNanos}，执行一次
     * force；否则不做任何事。
     */
    public synchronized boolean forceIfDue(long intervalNanos) {
        if (intervalNanos < 0L) {
            throw new IllegalArgumentException("intervalNanos must be >= 0");
        }
        ensureOpen();
        if (pendingRecords == 0L) {
            return false;
        }
        long remainingNanos = intervalNanos - (System.nanoTime() - firstPendingNanos);
        if (pendingRecords < forceBatchRecords && remainingNanos > 0L) {
            return false;
        }
        flushBuffer();
        forcePendingLocked();
        return true;
    }

    /**
     * 距下一次强制 force 的等待时间（纳秒）。
     *
     * @return 没有待提交记录时返回 {@link Long#MAX_VALUE}；已到触发条件时返回 0
     */
    public synchronized long nanosUntilForce(long intervalNanos) {
        if (intervalNanos < 0L) {
            throw new IllegalArgumentException("intervalNanos must be >= 0");
        }
        ensureOpen();
        if (pendingRecords == 0L) {
            return Long.MAX_VALUE;
        }
        if (pendingRecords >= forceBatchRecords) {
            return 0L;
        }
        long remainingNanos = intervalNanos - (System.nanoTime() - firstPendingNanos);
        return Math.max(0L, remainingNanos);
    }

    private void forcePendingLocked() {
        long start = System.nanoTime();
        try {
            channel.force(false);
        } catch (IOException e) {
            throw new UncheckedIOException("failed to force message WAL file", e);
        }
        lastForceDurationNanos = System.nanoTime() - start;
        forceCount++;
        pendingRecords = 0L;
        pendingBatches = 0L;
        firstPendingNanos = 0L;
    }

    private void rollFile() {
        commit();
        try {
            channel.close();
        } catch (IOException e) {
            throw new UncheckedIOException("failed to close message WAL file", e);
        }
        openNewFile(lastSequence + 1L);
    }

    private void writeFully(ByteBuffer buffer) throws IOException {
        while (buffer.hasRemaining()) {
            channel.write(buffer);
        }
    }

    private void ensureOpen() {
        if (closed) {
            throw new IllegalStateException("message WAL writer is closed");
        }
    }

    @Override
    public synchronized void close() {
        if (closed) {
            return;
        }
        commit();
        try {
            channel.close();
        } catch (IOException e) {
            throw new UncheckedIOException("failed to close message WAL file", e);
        } finally {
            closed = true;
        }
    }

    public Path root() {
        return root;
    }

    public MessageWalKind kind() {
        return kind;
    }

    public int slot() {
        return slot;
    }

    /** 每个文件容纳的批次记录数。 */
    public int batchRecordsPerFile() {
        return batchRecordsPerFile;
    }

    /** 兼容旧名称：返回每个文件容纳的批次记录数。 */
    public int messagesPerFile() {
        return batchRecordsPerFile;
    }

    public Path dir() {
        return dir;
    }

    /** 最后一个已写入/已读取批次的序列号（批次级）。 */
    public synchronized long lastSequence() {
        return lastSequence;
    }

    /** 当前文件内已写入的批次记录数（1000/文件，不含批内业务消息条数）。 */
    public synchronized long recordsInFile() {
        return recordsInFile;
    }

    /** 待提交的业务消息条数（按批次内 records.size() 累加，用于 force 阈值/监控）。 */
    public long pendingRecords() {
        return pendingRecords;
    }

    /** 待提交的批次记录数。 */
    public long pendingBatches() {
        return pendingBatches;
    }

    /** 当前 writer 的 force 批记录数阈值（按业务消息条数）。 */
    public int forceBatchRecords() {
        return forceBatchRecords;
    }

    /** 启动时最新 WAL 文件的校验/修正结果（无文件时 file 为 null、lastSequence 为 0）。 */
    public MessageWalStartupRecovery.Result startupRecovery() {
        return startupRecovery;
    }

    public synchronized long fileFrom() {
        return fileFrom;
    }

    public synchronized long fileTo() {
        return fileTo;
    }

    /** 当前正在写的 WAL 文件。 */
    public synchronized Path currentFile() {
        return MessageWalFiles.filePath(root, kind, slot, fileFrom, fileTo);
    }

    /** 成功执行 {@code force(false)} 的次数。 */
    public synchronized long forceCount() {
        return forceCount;
    }

    /** 最近一次成功 force 的耗时（纳秒）。 */
    public synchronized long lastForceDurationNanos() {
        return lastForceDurationNanos;
    }
}
