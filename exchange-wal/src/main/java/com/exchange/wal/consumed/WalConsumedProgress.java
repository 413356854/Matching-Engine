package com.exchange.wal.consumed;

import com.exchange.wal.MessageWalKind;
import com.exchange.wal.WalBatchRecord;
import java.util.Comparator;

/**
 * 一条上游 consumed 通道的已消费批次进度。
 *
 * <p>{@code msgType} 是 {@link WalConsumedMsgType}：普通 WAL 批次通道
 * {@code ORDER_INSERT}/{@code ORDER_UPDATE}/{@code ACCOUNT} 由批次记录的
 * {@link WalBatchRecord.TypeSource} 映射；{@code ORDER_CANCEL}/{@code ORDER_FREEZE_ACK}
 * 由 Order update 的 settle ack 控制流确认，没有对应的主 WAL 文件。
 * Order Slot 的多条通道共享同一个批次序列号空间，因此必须按 msgType 分别记录进度。
 * {@code sequence} 为 0 表示该通道尚未消费任何批次。</p>
 *
 * @param slotSource 批次所属的 WAL Slot
 * @param msgType    consumed 消息类型（批次 typeSource 或 settle ack 原始消息类型）
 * @param sequence   该通道最后已消费的批次序列号
 */
public record WalConsumedProgress(
        int slotSource,
        WalConsumedMsgType msgType,
        long sequence) {

    /** 固定快照排序：先按 slotSource、再按 msgType code，保证检查点字节可复现。 */
    public static final Comparator<WalConsumedProgress> ORDER =
            Comparator.comparingInt(WalConsumedProgress::slotSource)
                    .thenComparingInt(progress -> progress.msgType().code());

    public WalConsumedProgress {
        if (slotSource < 0) {
            throw new IllegalArgumentException("slotSource must be >= 0: " + slotSource);
        }
        if (msgType == null) {
            throw new IllegalArgumentException("msgType must not be null");
        }
        if (sequence < 0L) {
            throw new IllegalArgumentException("sequence must be >= 0: " + sequence);
        }
    }

    /** 兼容旧调用：由 WAL 批次 typeSource 构造普通批次通道进度。 */
    public WalConsumedProgress(
            int slotSource, WalBatchRecord.TypeSource msgType, long sequence) {
        this(slotSource, WalConsumedMsgType.fromBatchTypeSource(msgType), sequence);
    }

    /** 该来源类型所属的 WAL 种类（ORDER_INSERT/UPDATE→ORDER，ACCOUNT→ACCOUNT）。 */
    public MessageWalKind walKind() {
        return msgType.walKind();
    }

    /** 来源类型到 WAL 种类的映射；LEGACY_MESSAGE 不属于已消费进度通道。 */
    public static MessageWalKind kindOf(WalBatchRecord.TypeSource msgType) {
        return WalConsumedMsgType.fromBatchTypeSource(msgType).walKind();
    }
}
