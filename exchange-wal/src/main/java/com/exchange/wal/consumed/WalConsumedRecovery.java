package com.exchange.wal.consumed;

import com.exchange.wal.MessageWalFiles;
import com.exchange.wal.MessageWalKind;
import com.exchange.wal.MessageWalReader;
import com.exchange.wal.WalBatchRecord;
import com.exchange.wal.WalCorruptionException;
import com.exchange.wal.WalReadResult;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.EnumMap;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * 旧版检查点校验/补齐扫描，仅用于首次升级时建立全局基线；新恢复入口是
 * {@link WalConsumedStartup}，不再用 WAL 扫描猜 consumed 提交进度。
 *
 * 从 consumed 检查点恢复某条 WAL 通道的已消费进度，并只扫描检查点之后的 WAL 尾部补齐。
 *
 * <p>“检查点最远进度”取该 Slot 本地所有普通 WAL 批次通道进度的最大值。检查点超过当前已
 * 持久化 WAL 尾（可能因为 tracker 在 WAL writer force 前已写出检查点，随后进程崩溃）时，
 * 该 Slot 的普通批次通道检查点整体不用，回退为从 WAL 文件头开始扫描；这样实时进度只反映
 * WAL 中真实存在的批次，不会把已丢失的尾部当作已消费。</p>
 *
 * <p>扫描从首个覆盖到检查点之后的文件的 {@code from} 开始，严格按批次 sequence
 * {@code +1} 校验（含跨文件衔接）。小于当前期望序列号的批次视为重复候选：当前扫描前缀
 * 或 WAL 目录同号原始批次逐字段（含每条 payload 字节）比较一致则忽略；找不到同号原始内容
 * 或内容不一致，以及出现断号，均抛出 {@link WalCorruptionException}，不能把损坏 WAL
 * 猜测成有效消费进度。最新文件本身的断号备份/截断由
 * {@link com.exchange.wal.MessageWalStartupRecovery} 在 writer 构造时完成。</p>
 *
 * <p>settle ack 通道（{@code ORDER_CANCEL}/{@code ORDER_FREEZE_ACK}）不是 WAL 文件推进的，
 * 不参与“从哪个 WAL sequence 开始扫描”的最大值判断，也不会被 WAL 扫描改写；其检查点/latest
 * 中已有的确认进度始终保留（即使普通批次检查点超前而被丢弃）。</p>
 *
 * <p>旧 WAL 单条帧（{@code LEGACY_MESSAGE}）没有上游 msgType 语义，只推进扫描位置，
 * 不进入任何 {@code (slotSource, msgType)} 进度通道。</p>
 */
@Deprecated
public final class WalConsumedRecovery {

    private WalConsumedRecovery() {
    }

    /**
     * @param root                WAL 根目录
     * @param kind                WAL 种类
     * @param slot                WAL Slot
     * @param checkpointProgress  {@link WalConsumedFiles#loadProgress} 的结果（可含其他
     *                            Slot/种类的通道，本方法只取本 Slot 本 kind 的项）
     * @param durableLastSequence 当前 WAL writer 已恢复到的最后一个持久化批次序列号；
     *                            0 表示尚无批次
     * @return 本 Slot 全部有进度通道的最终值（未消费的通道不包含，读取方按 0 处理）
     */
    public static List<WalConsumedProgress> recoverSlot(
            Path root,
            MessageWalKind kind,
            int slot,
            List<WalConsumedProgress> checkpointProgress,
            long durableLastSequence) {
        if (root == null) {
            throw new IllegalArgumentException("root must not be null");
        }
        if (kind == null) {
            throw new IllegalArgumentException("kind must not be null");
        }
        if (slot < 0) {
            throw new IllegalArgumentException("slot must be >= 0: " + slot);
        }
        if (checkpointProgress == null) {
            throw new IllegalArgumentException("checkpointProgress must not be null");
        }
        if (durableLastSequence < 0L) {
            throw new IllegalArgumentException(
                    "durableLastSequence must be >= 0: " + durableLastSequence);
        }

        Map<WalConsumedMsgType, Long> progress = new EnumMap<>(WalConsumedMsgType.class);
        long checkpointMax = 0L;
        for (WalConsumedProgress item : checkpointProgress) {
            if (item == null || item.walKind() != kind || item.slotSource() != slot
                    || item.sequence() == 0L) {
                continue;
            }
            Long previous = progress.get(item.msgType());
            if (previous == null || item.sequence() > previous) {
                progress.put(item.msgType(), item.sequence());
            }
            // settle ack 通道不是由 WAL 文件推进的，不参与“扫描到哪一段 WAL 尾部”的判断；
            // 但它的外部确认进度仍保留，并随结果一起恢复。
            if (item.msgType().walFileBacked()) {
                checkpointMax = Math.max(checkpointMax, item.sequence());
            }
        }
        if (checkpointMax > 0L && !checkpointMatchesWal(
                root, kind, slot, progress, checkpointMax, durableLastSequence)) {
            // 检查点领先于持久化 WAL，或其所记普通批次 seq/type 在当前 WAL 中不存在
            // （例如断号修正后旧检查点仍有残留），不能信该 Slot 的普通批次检查点，
            // 回退为完整 WAL 扫描。settle ack 是下游已处理的外部确认，与 WAL 持久化尾部
            // 无关，保留。
            progress.entrySet().removeIf(entry -> entry.getKey().walFileBacked());
            checkpointMax = 0L;
        }

        long scannedLast = checkpointMax;
        if (checkpointMax < durableLastSequence) {
            scannedLast = scanTail(
                    root, kind, slot, durableLastSequence, checkpointMax, progress);
        } else if (durableLastSequence > 0L) {
            // 检查点已经覆盖到主序列号尾部时，仍重新处理最后一份 WAL 文件：补齐检查点里
            // 尚未推进的通道，同时再次验证最新文件的严格连续性和重复内容。
            scannedLast = scanLastFile(
                    root, kind, slot, durableLastSequence, checkpointMax, progress);
        }
        if (scannedLast != durableLastSequence) {
            throw new WalCorruptionException(
                    "WAL consumed recovery did not reach durable tail: expected="
                            + durableLastSequence + " actual=" + scannedLast
                            + " kind=" + kind + " slot=" + slot);
        }

        List<WalConsumedProgress> result = new ArrayList<>(progress.size());
        for (Map.Entry<WalConsumedMsgType, Long> entry : progress.entrySet()) {
            result.add(new WalConsumedProgress(slot, entry.getKey(), entry.getValue()));
        }
        result.sort(WalConsumedProgress.ORDER);
        return List.copyOf(result);
    }

    /**
     * 普通批次检查点中的每个非零值都必须在当前有效 WAL 中有同 sequence、同 typeSource
     * 的原始批次；否则说明检查点属于被修正/丢失的 WAL 时间线，整 Slot 的普通批次检查点
     * 不可信。仅校验少量通道值，不重新扫描整段历史。
     */
    private static boolean checkpointMatchesWal(
            Path root,
            MessageWalKind kind,
            int slot,
            Map<WalConsumedMsgType, Long> progress,
            long checkpointMax,
            long durableLastSequence) {
        if (checkpointMax > durableLastSequence) {
            return false;
        }
        MessageWalReader reader = new MessageWalReader(root, kind, slot);
        for (Map.Entry<WalConsumedMsgType, Long> entry : progress.entrySet()) {
            if (!entry.getKey().walFileBacked()) {
                continue;
            }
            WalBatchRecord batch = findReference(
                    root, kind, slot, reader, entry.getValue(), null);
            if (batch == null
                    || batch.typeSource() == WalBatchRecord.TypeSource.LEGACY_MESSAGE
                    || WalConsumedMsgType.fromBatchTypeSource(batch.typeSource())
                            != entry.getKey()) {
                return false;
            }
        }
        return true;
    }

    /**
     * 扫描检查点覆盖范围之后的 WAL 尾部并更新 progress，返回按严格连续校验得到的最后一个
     * 批次序列号。
     */
    private static long scanTail(
            Path root,
            MessageWalKind kind,
            int slot,
            long durableLastSequence,
            long checkpointMax,
            Map<WalConsumedMsgType, Long> progress) {
        List<MessageWalFiles.FileRange> toScan = new ArrayList<>();
        for (MessageWalFiles.FileRange file : MessageWalFiles.files(root, kind, slot)) {
            if (file.to() > checkpointMax) {
                toScan.add(file);
            }
        }
        if (toScan.isEmpty()) {
            throw new WalCorruptionException(
                    "WAL consumed recovery has no WAL file covering tail: expected="
                            + durableLastSequence + " checkpoint=" + checkpointMax
                            + " kind=" + kind + " slot=" + slot);
        }
        return scanFiles(root, kind, slot, toScan, checkpointMax, progress);
    }

    private static long scanLastFile(
            Path root,
            MessageWalKind kind,
            int slot,
            long durableLastSequence,
            long checkpointMax,
            Map<WalConsumedMsgType, Long> progress) {
        List<MessageWalFiles.FileRange> files = MessageWalFiles.files(root, kind, slot);
        if (files.isEmpty()) {
            throw new WalCorruptionException(
                    "WAL consumed recovery has no last WAL file: expected="
                            + durableLastSequence + " checkpoint=" + checkpointMax
                            + " kind=" + kind + " slot=" + slot);
        }
        return scanFiles(
                root, kind, slot, List.of(files.get(files.size() - 1)),
                checkpointMax, progress);
    }

    private static long scanFiles(
            Path root,
            MessageWalKind kind,
            int slot,
            List<MessageWalFiles.FileRange> toScan,
            long checkpointMax,
            Map<WalConsumedMsgType, Long> progress) {
        MessageWalReader reader = new MessageWalReader(root, kind, slot);
        Map<Long, WalBatchRecord> loaded = new HashMap<>();
        Long expected = null;
        for (MessageWalFiles.FileRange file : toScan) {
            if (expected == null) {
                expected = file.from();
                if (checkpointMax > 0L && file.from() > checkpointMax + 1L) {
                    throw gap(kind, slot, file.path(), checkpointMax + 1L, file.from());
                }
            } else if (expected != file.from()) {
                throw gap(kind, slot, file.path(), expected, file.from());
            }
            WalReadResult result = reader.readFile(file.path());
            for (WalBatchRecord batch : result.batches()) {
                long sequence = batch.sequence();
                if (sequence == expected) {
                    loaded.put(sequence, batch);
                    expected++;
                } else if (sequence > expected) {
                    throw gap(kind, slot, file.path(), expected, sequence);
                } else {
                    WalBatchRecord reference = loaded.get(sequence);
                    if (reference == null) {
                        reference = findReference(
                                root, kind, slot, reader, sequence, file.path());
                    }
                    if (reference == null) {
                        throw new WalCorruptionException(
                                "WAL consumed recovery duplicate sequence has no loaded"
                                        + " reference: kind=" + kind + " slot=" + slot
                                        + " sequence=" + sequence + " file=" + file.path());
                    }
                    if (!reference.sameContent(batch)) {
                        throw new WalCorruptionException(
                                "WAL consumed recovery duplicate sequence content mismatch:"
                                        + " kind=" + kind + " slot=" + slot
                                        + " sequence=" + sequence + " file=" + file.path());
                    }
                    continue;
                }
                if (batch.typeSource() == WalBatchRecord.TypeSource.LEGACY_MESSAGE) {
                    continue;
                }
                WalConsumedMsgType msgType =
                        WalConsumedMsgType.fromBatchTypeSource(batch.typeSource());
                if (msgType.walKind() != kind) {
                    throw new WalCorruptionException(
                            "WAL consumed recovery kind mismatch: kind=" + kind
                                    + " msgType=" + batch.typeSource()
                                    + " file=" + file.path());
                }
                Long previous = progress.get(msgType);
                if (previous == null || sequence > previous) {
                    progress.put(msgType, sequence);
                }
            }
        }
        return expected == null ? checkpointMax : expected - 1L;
    }

    private static WalCorruptionException gap(
            MessageWalKind kind, int slot, Path file, long expected, long actual) {
        return new WalCorruptionException(
                "WAL consumed recovery sequence gap: kind=" + kind + " slot=" + slot
                        + " expected=" + expected + " actual=" + actual + " file=" + file);
    }

    private static WalBatchRecord findReference(
            Path root,
            MessageWalKind kind,
            int slot,
            MessageWalReader reader,
            long sequence,
            Path currentFile) {
        for (MessageWalFiles.FileRange range : MessageWalFiles.files(root, kind, slot)) {
            if ((currentFile != null && range.path().equals(currentFile))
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
}
