package com.exchange.wal;

import java.nio.file.Path;
import java.util.List;

/**
 * 单 Slot 消息 WAL 的增量回放读取器（备份模式使用）。
 *
 * <p>按文件 from 升序、文件内批次顺序读取完整批次（{@link WalBatchRecord}），并校验批次
 * 序列号与上次读取到的批次序列号 +1 严格连续（一个批次一个序列号，批内记录不单独编号）；
 * 跨滚动文件自动衔接。最后一个文件允许存在尚未写完的残缺尾批次帧：读取停在残缺帧起点，不推进偏移，
 * 等写入方补齐后下一次 {@link #readAvailable} 会从该位置继续读取；非末文件出现残缺/损坏
 * 则 fail-fast 抛出 {@link WalCorruptionException}。</p>
 *
 * <p>读取是流式的（逐批回调），不会把整个文件记录一次性放进内存。非线程安全，调用方
 * 需按 Slot 串行调用。</p>
 */
public final class MessageWalReplayReader {

    /** 逐条消费回调（批次展开后的单条记录）。 */
    @FunctionalInterface
    public interface RecordConsumer {
        void accept(WalRecord record);
    }

    /** 逐批消费回调。 */
    @FunctionalInterface
    public interface BatchConsumer {
        void accept(WalBatchRecord batch);
    }

    private final Path root;
    private final MessageWalKind kind;
    private final int slot;
    private final MessageWalReader reader;

    private Path currentFile;
    private long fileOffset;
    private long expectedSequence = -1L;
    private long lastSequence;

    public MessageWalReplayReader(Path root, MessageWalKind kind, int slot) {
        this(root, kind, slot, WalFormat.DEFAULT_MAX_PAYLOAD_BYTES);
    }

    public MessageWalReplayReader(
            Path root, MessageWalKind kind, int slot, int maxPayloadBytes) {
        if (root == null) {
            throw new IllegalArgumentException("root must not be null");
        }
        if (kind == null) {
            throw new IllegalArgumentException("kind must not be null");
        }
        if (slot < 0) {
            throw new IllegalArgumentException("slot must be >= 0: " + slot);
        }
        this.root = root;
        this.kind = kind;
        this.slot = slot;
        this.reader = new MessageWalReader(root, kind, slot, maxPayloadBytes);
    }

    /**
     * 读取当前所有可读的完整批次并逐批回调，返回本次读取并回调的批次记录数。
     */
    public int readAvailableBatches(BatchConsumer consumer) {
        if (consumer == null) {
            throw new IllegalArgumentException("consumer must not be null");
        }
        List<MessageWalFiles.FileRange> listed = MessageWalFiles.files(root, kind, slot);
        if (listed.isEmpty()) {
            return 0;
        }
        int index;
        if (currentFile == null) {
            index = 0;
            currentFile = listed.get(0).path();
            fileOffset = 0L;
            expectedSequence = listed.get(0).from();
        } else {
            index = indexOf(listed, currentFile);
            if (index < 0) {
                throw new WalCorruptionException(
                        "message WAL file disappeared while replaying: " + currentFile);
            }
        }
        int[] consumed = {0};
        while (index < listed.size()) {
            MessageWalFiles.FileRange range = listed.get(index);
            currentFile = range.path();
            boolean lastFile = index == listed.size() - 1;
            MessageWalReader.ScanResult scan = reader.scanBatchesFrom(
                    currentFile, fileOffset, lastFile, batch -> {
                        if (batch.sequence() != expectedSequence) {
                            throw new WalCorruptionException(
                                    "message WAL sequence gap while replaying: expected "
                                            + expectedSequence + " got " + batch.sequence()
                                            + " file=" + currentFile);
                        }
                        expectedSequence = batch.sequence() + 1L;
                        lastSequence = batch.sequence();
                        consumed[0]++;
                        consumer.accept(batch);
                    });
            fileOffset = scan.nextOffset();
            if (scan.tailTruncated()) {
                break;
            }
            if (lastFile) {
                break;
            }
            index++;
            fileOffset = 0L;
        }
        return consumed[0];
    }

    /**
     * 读取当前所有可读的完整批次并逐条回调（批内记录共享该批次的 {@code sequence}）。
     *
     * @return 本次读取并回调的记录条数（0 表示暂无新记录或仅剩残缺尾记录）
     */
    public int readAvailable(RecordConsumer consumer) {
        if (consumer == null) {
            throw new IllegalArgumentException("consumer must not be null");
        }
        int[] payloadCount = {0};
        readAvailableBatches(batch -> {
            for (byte[] payload : batch.records()) {
                payloadCount[0]++;
                consumer.accept(new WalRecord(
                        batch.sequence(), MessageWalWriter.EVENT_MESSAGE, payload));
            }
        });
        return payloadCount[0];
    }

    private static int indexOf(List<MessageWalFiles.FileRange> files, Path path) {
        for (int i = 0; i < files.size(); i++) {
            if (files.get(i).path().equals(path)) {
                return i;
            }
        }
        return -1;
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

    /** 已读到的最后一条记录序列号（尚无记录时为 0）。 */
    public long lastSequence() {
        return lastSequence;
    }

    /** 下一条期望的序列号（尚未发现任何文件时为 -1）。 */
    public long expectedSequence() {
        return expectedSequence;
    }

    /** 当前读取文件内的下一个字节偏移。 */
    public long fileOffset() {
        return fileOffset;
    }

    /** 当前读取的 WAL 文件路径（尚无文件时为 null）。 */
    public Path currentFile() {
        return currentFile;
    }
}
