package com.exchange.wal.consumed;

import com.exchange.wal.MessageWalFiles;
import com.exchange.wal.MessageWalKind;
import com.exchange.wal.MessageWalReader;
import com.exchange.wal.WalBatchRecord;
import com.exchange.wal.WalReadResult;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.EnumMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * WAL 启动时全局提交快照的装载/迁移与按提交边界截断 WAL 的入口。
 *
 * <p>新格式 {@code consumed.commit} 存在时只读取其最后一条完整记录，不再扫描历史 WAL 来
 * 猜 consumed 进度。旧版 {@code *.consumed / consumed.latest} 只用于首次升级的一次性基线：
 * 在停写前提下按旧恢复逻辑校验 WAL 全量，建立 commitSeq=1 的全局基线；此后旧文件一律不再
 * 参与恢复。</p>
 */
@SuppressWarnings("deprecation")
public final class WalConsumedStartup {

    private WalConsumedStartup() {
    }

    /**
     * 读取全局提交日志最后一条记录；不存在时建立一次性基线并写入 commitSeq=1。
     */
    public static WalConsumedCommit loadOrBootstrap(
            Path walRoot, int orderSlots, int accountSlots) {
        if (walRoot == null) {
            throw new IllegalArgumentException("walRoot must not be null");
        }
        if (orderSlots < 0 || accountSlots < 0) {
            throw new IllegalArgumentException(
                    "slot counts must be >= 0: order=" + orderSlots
                            + " account=" + accountSlots);
        }
        WalConsumedCommit existing = WalConsumedCommitLog.loadLastAndRepair(walRoot);
        if (existing != null) {
            validateTopology(existing, orderSlots, accountSlots);
            return existing;
        }
        WalConsumedCommit baseline = legacyBaseline(walRoot, orderSlots, accountSlots);
        WalConsumedCommitLog.append(walRoot, baseline);
        return baseline;
    }

    private static void validateTopology(
            WalConsumedCommit commit, int orderSlots, int accountSlots) {
        if (commit.accountApplied().size() != accountSlots) {
            throw new IllegalArgumentException(
                    "WAL consumed commit account slot count mismatch: committed="
                            + commit.accountApplied().size() + " configured=" + accountSlots);
        }
        for (WalConsumedProgress item : commit.progress()) {
            int slots = item.msgType().walKind() == MessageWalKind.ORDER
                    ? orderSlots : accountSlots;
            if (item.slotSource() >= slots) {
                throw new IllegalArgumentException(
                        "WAL consumed commit slot out of topology: channel=" + item.msgType()
                                + " slot=" + item.slotSource() + " configured=" + slots);
            }
        }
        for (int slot = 0; slot < accountSlots; slot++) {
            for (WalOrderAppliedProgress progress
                    : commit.accountApplied().get(slot).orderApplied()) {
                if (progress.orderSlot() < 0 || progress.orderSlot() >= orderSlots) {
                    throw new IllegalArgumentException(
                            "WAL consumed commit order applied slot out of topology: "
                                    + progress.orderSlot() + " configured=" + orderSlots);
                }
            }
        }
    }

    /** 从全局提交快照恢复 applied 水位对象（所有 Account Slot 的完整快照都在同一记录内）。 */
    public static WalAppliedWatermarks appliedFrom(
            WalConsumedCommit commit, int orderSlots, int accountSlots) {
        if (commit.accountApplied().size() != accountSlots) {
            throw new IllegalArgumentException(
                    "account applied count mismatch: committed="
                            + commit.accountApplied().size() + " configured=" + accountSlots);
        }
        WalAppliedWatermarks applied = new WalAppliedWatermarks(orderSlots, accountSlots);
        for (int slot = 0; slot < accountSlots; slot++) {
            applied.restore(slot, commit.accountApplied().get(slot));
        }
        return applied;
    }

    /**
     * 按全局提交快照截断所有 WAL：超过已提交边界的尾部删除；已提交边界内缺失或不匹配直接
     * 抛异常，不能把 commit 回退去迁就损坏的 WAL。
     *
     * @return 已提交前缀中所有 Order Slot 的 NEW_ORDER 最大 orderId（没有新单返回 0），
     *         供 WAL 订单号生成器重启后从该值继续自增
     */
    public static long truncateToCommitted(
            Path walRoot,
            WalConsumedCommit commit,
            int orderSlots,
            int accountSlots) {
        long maxOrderId = 0L;
        for (int slot = 0; slot < orderSlots; slot++) {
            Map<WalConsumedMsgType, Long> committed = new EnumMap<>(WalConsumedMsgType.class);
            committed.put(WalConsumedMsgType.ORDER_INSERT,
                    sequenceOf(commit, slot, WalConsumedMsgType.ORDER_INSERT));
            committed.put(WalConsumedMsgType.ORDER_UPDATE,
                    sequenceOf(commit, slot, WalConsumedMsgType.ORDER_UPDATE));
            maxOrderId = Math.max(maxOrderId, WalConsumedWalTruncator.truncateToCommitted(
                    walRoot, MessageWalKind.ORDER, slot, committed));
        }
        for (int slot = 0; slot < accountSlots; slot++) {
            Map<WalConsumedMsgType, Long> committed = new EnumMap<>(WalConsumedMsgType.class);
            committed.put(WalConsumedMsgType.ACCOUNT,
                    sequenceOf(commit, slot, WalConsumedMsgType.ACCOUNT));
            WalConsumedWalTruncator.truncateToCommitted(
                    walRoot, MessageWalKind.ACCOUNT, slot, committed);
        }
        return maxOrderId;
    }

    private static long sequenceOf(
            WalConsumedCommit commit, int slot, WalConsumedMsgType msgType) {
        for (WalConsumedProgress item : commit.progress()) {
            if (item.slotSource() == slot && item.msgType() == msgType) {
                return item.sequence();
            }
        }
        return 0L;
    }

    private static WalConsumedCommit legacyBaseline(
            Path walRoot, int orderSlots, int accountSlots) {
        List<WalConsumedProgress> legacyProgress = legacyProgress(walRoot);
        Map<Channel, Long> channels = new LinkedHashMap<>();
        for (int slot = 0; slot < orderSlots; slot++) {
            channels.put(new Channel(slot, WalConsumedMsgType.ORDER_INSERT), 0L);
            channels.put(new Channel(slot, WalConsumedMsgType.ORDER_UPDATE), 0L);
            channels.put(new Channel(slot, WalConsumedMsgType.ORDER_CANCEL), 0L);
            channels.put(new Channel(slot, WalConsumedMsgType.ORDER_FREEZE_ACK), 0L);
        }
        for (int slot = 0; slot < accountSlots; slot++) {
            channels.put(new Channel(slot, WalConsumedMsgType.ACCOUNT), 0L);
        }
        for (int slot = 0; slot < orderSlots; slot++) {
            recoverLegacySlot(walRoot, MessageWalKind.ORDER, slot, legacyProgress, channels);
        }
        for (int slot = 0; slot < accountSlots; slot++) {
            recoverLegacySlot(walRoot, MessageWalKind.ACCOUNT, slot, legacyProgress, channels);
        }
        List<WalConsumedProgress> progress = new ArrayList<>(channels.size());
        for (Map.Entry<Channel, Long> entry : channels.entrySet()) {
            progress.add(new WalConsumedProgress(
                    entry.getKey().slotSource, entry.getKey().msgType, entry.getValue()));
        }
        progress.sort(WalConsumedProgress.ORDER);

        WalAppliedWatermarks legacyApplied;
        try {
            legacyApplied = WalConsumedFiles.loadApplied(walRoot, orderSlots, accountSlots);
        } catch (RuntimeException e) {
            // 旧版恢复本来就把损坏的 applied 保守当 0；这里只影响重启补发裁剪，不会把
            // 未提交 WAL 当作提交。
            legacyApplied = new WalAppliedWatermarks(orderSlots, accountSlots);
        }
        List<WalAccountAppliedSnapshot> applied = new ArrayList<>(accountSlots);
        for (int slot = 0; slot < accountSlots; slot++) {
            applied.add(legacyApplied.snapshot(slot));
        }
        return new WalConsumedCommit(
                1L, progress, applied,
                java.util.Collections.nCopies(orderSlots, 0L),
                java.util.Collections.nCopies(accountSlots, 0L));
    }

    private static List<WalConsumedProgress> legacyProgress(Path walRoot) {
        try {
            return WalConsumedFiles.loadProgress(walRoot);
        } catch (RuntimeException e) {
            // 没有可用旧检查点时仍可以从 WAL 全量重建；损坏的 WAL 由 recoverSlot 严格校验。
            return List.of();
        }
    }

    private static void recoverLegacySlot(
            Path walRoot,
            MessageWalKind kind,
            int slot,
            List<WalConsumedProgress> legacyProgress,
            Map<Channel, Long> channels) {
        long durableLast = durableLastSequence(walRoot, kind, slot);
        List<WalConsumedProgress> recovered;
        if (!hasWalFiles(walRoot, kind, slot)) {
            durableLast = 0L;
        }
        recovered = WalConsumedRecovery.recoverSlot(
                walRoot, kind, slot, legacyProgress, durableLast);
        for (WalConsumedProgress item : recovered) {
            Channel channel = new Channel(item.slotSource(), item.msgType());
            if (channels.containsKey(channel)) {
                channels.put(channel, Math.max(channels.get(channel), item.sequence()));
            }
        }
    }

    private static boolean hasWalFiles(Path root, MessageWalKind kind, int slot) {
        return !MessageWalFiles.files(root, kind, slot).isEmpty();
    }

    private static long durableLastSequence(Path root, MessageWalKind kind, int slot) {
        List<MessageWalFiles.FileRange> files = MessageWalFiles.files(root, kind, slot);
        if (files.isEmpty()) {
            return 0L;
        }
        MessageWalFiles.FileRange last = files.get(files.size() - 1);
        WalReadResult result = new MessageWalReader(root, kind, slot).readFile(last.path());
        if (result.batches().isEmpty()) {
            return last.from() - 1L;
        }
        return result.batches().get(result.batches().size() - 1).sequence();
    }

    private record Channel(int slotSource, WalConsumedMsgType msgType) {
    }
}
