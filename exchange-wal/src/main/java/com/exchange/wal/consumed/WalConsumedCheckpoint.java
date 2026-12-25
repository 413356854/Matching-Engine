package com.exchange.wal.consumed;

import com.exchange.wal.MessageWalKind;
import com.exchange.wal.WalBatchRecord;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

/**
 * 旧版 WCCP 检查点，仅用于首次升级基线读取；运行时不再写入。
 *
 * 一个已写满 WAL 文件的 {@code consumed} 对标检查点。
 *
 * <p>检查点由触发它的完整 WAL 文件标识：{@code walKind/slotSource/fromSequence/toSequence}
 * 与 {@code order-0-wal-1-1000.bin} 对应的文件同名（扩展名为 {@code .consumed}）。
 * {@code triggerMsgType} 是该文件最后一个批次（序列号 {@code toSequence}）的来源类型。
 * {@code progress} 是写入检查点那一刻<b>所有</b>已跟踪 consumed 通道的实时进度快照，
 * 包含 Account/Order 的全部 Slot 与 msgType（含 settle ack 通道）；尚未消费的通道以
 * {@code sequence=0} 记录。v2 检查点（仅 Account WAL 文件）还携带触发它的 Account Slot
 * 自己独立的 applied 快照（该槽已应用到的 ACCOUNT 序列号，以及对每个 Order Slot 的
 * INSERT/UPDATE 来源 applied）。该 applied 与 raw consumed 分开保存，不能互相代替。</p>
 *
 * <p>该文件只用于加速重启定位“上游消息已消费到哪里”，不是状态快照，也不证明 WAL
 * 已 force 到同一序号；恢复时仍要用 WAL 尾部扫描校验/补齐，见
 * {@link WalConsumedRecovery}。</p>
 */
@Deprecated
public record WalConsumedCheckpoint(
        MessageWalKind walKind,
        int slotSource,
        long fromSequence,
        long toSequence,
        WalBatchRecord.TypeSource triggerMsgType,
        List<WalConsumedProgress> progress,
        WalAccountAppliedSnapshot accountApplied) {

    /** 兼容旧 v1 检查点：没有独立 applied 段。 */
    public WalConsumedCheckpoint(
            MessageWalKind walKind,
            int slotSource,
            long fromSequence,
            long toSequence,
            WalBatchRecord.TypeSource triggerMsgType,
            List<WalConsumedProgress> progress) {
        this(walKind, slotSource, fromSequence, toSequence,
                triggerMsgType, progress, WalAccountAppliedSnapshot.EMPTY);
    }

    public WalConsumedCheckpoint {
        if (walKind == null) {
            throw new IllegalArgumentException("walKind must not be null");
        }
        if (slotSource < 0) {
            throw new IllegalArgumentException("slotSource must be >= 0: " + slotSource);
        }
        if (fromSequence < 1L || toSequence < fromSequence) {
            throw new IllegalArgumentException(
                    "invalid consumed checkpoint range: " + fromSequence + ".." + toSequence);
        }
        if (triggerMsgType == null
                || triggerMsgType == WalBatchRecord.TypeSource.LEGACY_MESSAGE) {
            throw new IllegalArgumentException(
                    "invalid checkpoint trigger msgType: " + triggerMsgType);
        }
        if (WalConsumedProgress.kindOf(triggerMsgType) != walKind) {
            throw new IllegalArgumentException(
                    "trigger msgType " + triggerMsgType + " does not belong to " + walKind);
        }
        if (accountApplied == null) {
            accountApplied = WalAccountAppliedSnapshot.EMPTY;
        }
        if (walKind != MessageWalKind.ACCOUNT
                && !accountApplied.equals(WalAccountAppliedSnapshot.EMPTY)) {
            throw new IllegalArgumentException(
                    "only ACCOUNT WAL consumed checkpoints may carry account applied progress");
        }
        if (progress == null || progress.isEmpty()) {
            throw new IllegalArgumentException("checkpoint progress must not be empty");
        }
        WalConsumedMsgType triggerChannel =
                WalConsumedMsgType.fromBatchTypeSource(triggerMsgType);
        Set<Channel> seen = new HashSet<>();
        boolean triggerPresent = false;
        for (WalConsumedProgress entry : progress) {
            if (entry == null) {
                throw new IllegalArgumentException("checkpoint progress entry must not be null");
            }
            if (!seen.add(new Channel(entry.slotSource(), entry.msgType()))) {
                throw new IllegalArgumentException(
                        "duplicate checkpoint progress channel: slot=" + entry.slotSource()
                                + " msgType=" + entry.msgType());
            }
            if (entry.slotSource() == slotSource
                    && entry.walKind() == walKind
                    && entry.msgType().walFileBacked()
                    && entry.sequence() > toSequence) {
                throw new IllegalArgumentException(
                        "checkpoint progress ahead of triggering file: slot=" + entry.slotSource()
                                + " msgType=" + entry.msgType()
                                + " sequence=" + entry.sequence()
                                + " to=" + toSequence);
            }
            if (entry.slotSource() == slotSource && entry.msgType() == triggerChannel) {
                if (entry.sequence() != toSequence) {
                    throw new IllegalArgumentException(
                            "checkpoint trigger progress must end at file toSequence: expected="
                                    + toSequence + " actual=" + entry.sequence());
                }
                triggerPresent = true;
            }
        }
        if (!triggerPresent) {
            throw new IllegalArgumentException(
                    "checkpoint is missing trigger progress: slot=" + slotSource
                            + " msgType=" + triggerMsgType);
        }
        progress = progress.stream().sorted(WalConsumedProgress.ORDER).toList();
    }

    /** 触发本检查点的 WAL 文件批次记录数。 */
    public long batchRecordsInFile() {
        return toSequence - fromSequence + 1L;
    }

    private record Channel(int slotSource, WalConsumedMsgType msgType) {
    }
}
