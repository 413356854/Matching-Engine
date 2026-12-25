package com.exchange.wal.consumed;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

/**
 * 单一全局 consumed 提交快照。
 *
 * <p>WAL 不再按文件、按 Slot 写多份 {@code .consumed}。全局 {@code consumed.commit}
 * 日志中的每一条记录包含：全局提交序号、所有来源通道已提交前缀、所有 Account Slot
 * 的 applied 快照，以及 Order/Account Slot 已成功分发到下游 Aeron 的最高批次号。该记录
 * 写入成功即代表它覆盖的 Slot WAL 边界与来源进度已经提交；恢复时只能以这份记录为提交
 * 证明，超出它的 WAL 尾部全部是未提交数据。</p>
 *
 * @param commitSeq       全局单调递增提交序号，从 1 开始
 * @param progress       全部已跟踪通道的已提交批次进度（包含 sequence=0 的通道）
 * @param accountApplied 按 Account Slot 排列的 applied 快照
 * @param orderDistributed 按 Order Slot 排列的已分发最高批次号
 * @param accountDistributed 按 Account Slot 排列的已分发最高批次号
 */
public record WalConsumedCommit(
        long commitSeq,
        List<WalConsumedProgress> progress,
        List<WalAccountAppliedSnapshot> accountApplied,
        List<Long> orderDistributed,
        List<Long> accountDistributed) {

    /** 兼容旧代码/旧记录：没有 distributed 段时按空列表表示恢复为零。 */
    public WalConsumedCommit(
            long commitSeq,
            List<WalConsumedProgress> progress,
            List<WalAccountAppliedSnapshot> accountApplied) {
        this(commitSeq, progress, accountApplied, List.of(), List.of());
    }

    public static final Comparator<WalConsumedProgress> PROGRESS_ORDER =
            WalConsumedProgress.ORDER;
    public WalConsumedCommit {
        if (commitSeq < 1L) {
            throw new IllegalArgumentException("commitSeq must be >= 1: " + commitSeq);
        }
        if (progress == null) {
            throw new IllegalArgumentException("progress must not be null");
        }
        if (accountApplied == null) {
            throw new IllegalArgumentException("accountApplied must not be null");
        }
        List<WalConsumedProgress> sorted = new ArrayList<>(progress.size());
        Set<Channel> seen = new HashSet<>();
        for (WalConsumedProgress item : progress) {
            if (item == null) {
                throw new IllegalArgumentException("progress must not contain null");
            }
            if (!seen.add(new Channel(item.slotSource(), item.msgType()))) {
                throw new IllegalArgumentException(
                        "duplicate consumed commit channel: slotSource=" + item.slotSource()
                                + " msgType=" + item.msgType());
            }
            sorted.add(item);
        }
        sorted.sort(PROGRESS_ORDER);
        progress = List.copyOf(sorted);
        Set<Integer> seenApplied = new HashSet<>();
        for (int slot = 0; slot < accountApplied.size(); slot++) {
            WalAccountAppliedSnapshot snapshot = accountApplied.get(slot);
            if (snapshot == null) {
                throw new IllegalArgumentException(
                        "accountApplied[" + slot + "] must not be null");
            }
            if (!seenApplied.add(slot)) {
                throw new IllegalArgumentException("duplicate account applied slot: " + slot);
            }
        }
        accountApplied = List.copyOf(accountApplied);
        orderDistributed = nonNegative(orderDistributed, "orderDistributed");
        accountDistributed = nonNegative(accountDistributed, "accountDistributed");
    }

    private static List<Long> nonNegative(List<Long> values, String name) {
        if (values == null) {
            throw new IllegalArgumentException(name + " must not be null");
        }
        for (int slot = 0; slot < values.size(); slot++) {
            Long value = values.get(slot);
            if (value == null || value < 0L) {
                throw new IllegalArgumentException(
                        name + "[" + slot + "] must be >= 0: " + value);
            }
        }
        return List.copyOf(values);
    }

    public long accountAppliedSeq(int accountSlot) {
        if (accountSlot < 0 || accountSlot >= accountApplied.size()) {
            return 0L;
        }
        return accountApplied.get(accountSlot).accountAppliedSeq();
    }

    private record Channel(int slotSource, WalConsumedMsgType msgType) {
    }
}
