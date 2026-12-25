package com.exchange.wal;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.lang.System.Logger;
import java.lang.System.Logger.Level;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * WAL 重启时对<b>最后一份</b>文件做严格连续性校验和最小修正。
 *
 * <p>序列号以文件名的 {@code from} 为期望起点，一个批次一个号严格 {@code +1} 前进，
 * 跨过整个文件后仍要求连续。发现第一个断号时不修改任何字节，先把原文件完整复制为
 * 同目录下的 {@code <原文件名>.bak}，再把原文件截断到该断号帧之前；断号帧及其后的所有
 * 消息都属于修正时要删除的尾部。残尾（不完整帧）沿用原行为直接截断，不产生 {@code .bak}。</p>
 *
 * <p>若读取到小于当前期望序列号的批次，则在已接受的当前文件前缀中查找同号批次，并比较
 * sequence、slotSource、typeSource、recordCount 和每条 payload 字节：内容一致则作为重复
 * 记录忽略（不推进期望序列号），找不到同号已加载内容或内容不一致则抛出
 * {@link WalCorruptionException}，不修改文件并让 WAL 启动失败。</p>
 *
 * <p>尚无 WAL 文件时返回空结果，主序列号为 0。文件存在但被修正为空时仍保留文件及文件名
 * 区间，主序列号按该区间回退到 {@code from - 1}，以便下一条批次继续连续取号。</p>
 */
public final class MessageWalStartupRecovery {

    /** 断号修正前保存原文件的固定后缀。 */
    public static final String BACKUP_SUFFIX = ".bak";
    private static final Logger LOG =
            System.getLogger(MessageWalStartupRecovery.class.getName());

    private MessageWalStartupRecovery() {
    }

    /**
     * 最新 WAL 文件恢复结果。
     *
     * @param file           被校验的最后一份 WAL 文件；没有文件时为 null
     * @param batches        通过连续性校验且未被判定为重复的唯一批次
     * @param lastSequence   恢复后的主序列号（批次级）
     * @param truncated      本次是否截断过文件（含断号修正与残尾修正）
     * @param backupFile     断号修正生成的原文件备份；未因断号修正时为 null
     * @param duplicateBatches 忽略的同内容重复批次数
     */
    public record Result(
            Path file,
            List<WalBatchRecord> batches,
            long lastSequence,
            boolean truncated,
            Path backupFile,
            long duplicateBatches) {

        public Result {
            batches = List.copyOf(batches);
            if (lastSequence < 0L) {
                throw new IllegalArgumentException(
                        "lastSequence must be >= 0: " + lastSequence);
            }
            if (duplicateBatches < 0L) {
                throw new IllegalArgumentException(
                        "duplicateBatches must be >= 0: " + duplicateBatches);
            }
        }

        /** 是否因断号而备份并修正了原文件。 */
        public boolean repairedGap() {
            return backupFile != null;
        }
    }

    /** 读取并修正最后一份 WAL 文件（默认最大 payload）。 */
    public static Result recoverLastFile(
            Path root, MessageWalKind kind, int slot) {
        return recoverLastFile(root, kind, slot, WalFormat.DEFAULT_MAX_PAYLOAD_BYTES);
    }

    /**
     * 读取并修正最后一份 WAL 文件。此方法会写盘：断号时先生成 {@code .bak} 再截断原文件，
     * 残尾时直接截断到最后一个完整帧。内容冲突会抛出异常且不会截断原文件。
     */
    public static Result recoverLastFile(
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
        if (maxPayloadBytes < 1) {
            throw new IllegalArgumentException(
                    "maxPayloadBytes must be >= 1: " + maxPayloadBytes);
        }
        List<MessageWalFiles.FileRange> files =
                MessageWalFiles.files(root, kind, slot);
        if (files.isEmpty()) {
            return new Result(null, List.of(), 0L, false, null, 0L);
        }

        MessageWalFiles.FileRange last = files.get(files.size() - 1);
        MessageWalReader reader =
                new MessageWalReader(root, kind, slot, maxPayloadBytes);
        List<WalBatchRecord> accepted = new ArrayList<>();
        Map<Long, WalBatchRecord> acceptedBySequence = new LinkedHashMap<>();
        long[] expected = {last.from()};
        long[] gapOffset = {-1L};
        long[] duplicateBatches = {0L};
        long[] validBytes = {0L};
        boolean[] tailTruncated = {false};
        try {
            MessageWalReader.ScanResult scan = reader.scanBatchesWithOffsets(
                    last.path(), 0L, true, (batch, startOffset, endOffset) -> {
                        long sequence = batch.sequence();
                        long want = expected[0];
                        if (sequence == want) {
                            accepted.add(batch);
                            acceptedBySequence.put(sequence, batch);
                            expected[0] = want + 1L;
                        } else if (sequence > want) {
                            gapOffset[0] = startOffset;
                            throw GapSignal.INSTANCE;
                        } else {
                            WalBatchRecord reference = acceptedBySequence.get(sequence);
                            if (reference == null) {
                                reference = findReference(
                                        root, kind, slot, reader, sequence, last.path());
                            }
                            if (reference == null) {
                                throw new WalCorruptionException(
                                        "message WAL duplicate sequence has no loaded reference:"
                                                + " kind=" + kind + " slot=" + slot
                                                + " sequence=" + sequence
                                                + " file=" + last.path());
                            }
                            if (!reference.sameContent(batch)) {
                                throw new WalCorruptionException(
                                        "message WAL duplicate sequence content mismatch:"
                                                + " kind=" + kind + " slot=" + slot
                                                + " sequence=" + sequence
                                                + " file=" + last.path());
                            }
                            duplicateBatches[0]++;
                        }
                    });
            validBytes[0] = scan.nextOffset();
            tailTruncated[0] = scan.tailTruncated();
        } catch (GapSignal ignored) {
            // gapOffset 已指向首个断号帧的起始位置；修正时该帧及其后全部删除。
        }

        if (gapOffset[0] >= 0L) {
            Path backup = backupPath(last.path());
            backupOriginal(last.path(), backup);
            WalFiles.truncate(last.path(), gapOffset[0]);
            LOG.log(Level.WARNING,
                    "message WAL sequence gap repaired: kind=" + kind
                            + " slot=" + slot + " file=" + last.path()
                            + " backup=" + backup
                            + " validBytes=" + gapOffset[0]);
            return new Result(
                    last.path(), accepted, lastAcceptedSequence(accepted, last),
                    true, backup, duplicateBatches[0]);
        }
        if (tailTruncated[0]) {
            WalFiles.truncate(last.path(), validBytes[0]);
        }
        return new Result(
                last.path(), accepted, lastAcceptedSequence(accepted, last),
                tailTruncated[0], null, duplicateBatches[0]);
    }

    /** 指定 WAL 文件对应的 {@code .bak} 备份路径。 */
    public static Path backupPath(Path file) {
        if (file == null) {
            throw new IllegalArgumentException("file must not be null");
        }
        return file.resolveSibling(file.getFileName().toString() + BACKUP_SUFFIX);
    }

    private static long lastAcceptedSequence(
            List<WalBatchRecord> accepted, MessageWalFiles.FileRange file) {
        return accepted.isEmpty()
                ? file.from() - 1L : accepted.get(accepted.size() - 1).sequence();
    }

    /**
     * 在当前文件已经接受的批次中找不到同号内容时，再到其它 WAL 文件里读取该序列号的
     * 原始批次作为一致性对照。此路径只在出现“小于期望序列号”的记录时触发。
     */
    private static WalBatchRecord findReference(
            Path root,
            MessageWalKind kind,
            int slot,
            MessageWalReader reader,
            long sequence,
            Path currentFile) {
        for (MessageWalFiles.FileRange range : MessageWalFiles.files(root, kind, slot)) {
            if (range.path().equals(currentFile)
                    || sequence < range.from() || sequence > range.to()) {
                continue;
            }
            WalReadResult result = reader.readFile(range.path());
            for (WalBatchRecord candidate : result.batches()) {
                if (candidate.sequence() == sequence) {
                    return candidate;
                }
            }
        }
        return null;
    }

    private static void backupOriginal(Path file, Path backup) {
        try {
            Files.copy(file, backup, StandardCopyOption.REPLACE_EXISTING);
            try (FileChannel channel = FileChannel.open(
                    backup, StandardOpenOption.WRITE)) {
                channel.force(true);
            }
        } catch (IOException e) {
            throw new UncheckedIOException(
                    "failed to backup message WAL before gap repair: " + file, e);
        }
    }

    /** 中断扫描并保留已捕获断号偏移的控制流异常，不携带堆栈。 */
    private static final class GapSignal extends RuntimeException {
        private static final GapSignal INSTANCE = new GapSignal();

        private GapSignal() {
            super(null, null, false, false);
        }
    }
}
