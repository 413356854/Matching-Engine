package com.exchange.wal.consumed;

import com.exchange.common.rpc.SettleAckBatchRecordCodec;
import com.exchange.wal.MessageWalKind;
import com.exchange.wal.WalBatchRecord;

/**
 * consumed 进度通道的消息类型（msgType）。
 *
 * <p>前三种与 WAL 批次记录的 {@link WalBatchRecord.TypeSource} 一一对应，由 WAL 文件
 * 批次进度推进；{@code ORDER_CANCEL}/{@code ORDER_FREEZE_ACK} 是 Order update 线程
 * 通过独立 settle ack 控制流确认的原始 update 消息类型，不存在对应的 WAL 批次文件。</p>
 */
public enum WalConsumedMsgType {
    ORDER_INSERT(1, MessageWalKind.ORDER, true),
    ORDER_UPDATE(2, MessageWalKind.ORDER, true),
    ACCOUNT(3, MessageWalKind.ACCOUNT, true),
    ORDER_CANCEL(4, MessageWalKind.ORDER, false),
    ORDER_FREEZE_ACK(5, MessageWalKind.ORDER, false);

    private final byte code;
    private final MessageWalKind walKind;
    private final boolean walFileBacked;

    WalConsumedMsgType(int code, MessageWalKind walKind, boolean walFileBacked) {
        this.code = (byte) code;
        this.walKind = walKind;
        this.walFileBacked = walFileBacked;
    }

    /** 检查点线格式中的 msgType 字节值。 */
    public byte code() {
        return code;
    }

    /** 该通道所属的 WAL 种类（均为 Order 或 Account Slot 维度）。 */
    public MessageWalKind walKind() {
        return walKind;
    }

    /**
     * 是否属于由普通 WAL 批次记录推进的通道。只有这类通道在 sequence 整除每文件批次数时
     * 写 numbered {@code *.consumed} 文件；settle ack 通道由每秒固定名快照覆盖写。
     */
    public boolean walFileBacked() {
        return walFileBacked;
    }

    public static WalConsumedMsgType fromCode(byte code) {
        for (WalConsumedMsgType type : values()) {
            if (type.code == code) {
                return type;
            }
        }
        throw new IllegalArgumentException("invalid consumed progress msgType: " + code);
    }

    /** 由 WAL 批次 typeSource 映射到对应的 consumed 进度通道。 */
    public static WalConsumedMsgType fromBatchTypeSource(
            WalBatchRecord.TypeSource typeSource) {
        if (typeSource == null) {
            throw new IllegalArgumentException("typeSource must not be null");
        }
        return switch (typeSource) {
            case ORDER_INSERT -> ORDER_INSERT;
            case ORDER_UPDATE -> ORDER_UPDATE;
            case ACCOUNT -> ACCOUNT;
            case LEGACY_MESSAGE -> throw new IllegalArgumentException(
                    "LEGACY_MESSAGE is not a consumed-progress channel: " + typeSource);
        };
    }

    /** 文件批次通道对应的 WAL 批次 typeSource。 */
    public WalBatchRecord.TypeSource batchTypeSource() {
        return switch (this) {
            case ORDER_INSERT -> WalBatchRecord.TypeSource.ORDER_INSERT;
            case ORDER_UPDATE -> WalBatchRecord.TypeSource.ORDER_UPDATE;
            case ACCOUNT -> WalBatchRecord.TypeSource.ACCOUNT;
            case ORDER_CANCEL, ORDER_FREEZE_ACK -> throw new IllegalStateException(
                    "settle ack channel has no WAL batch typeSource: " + this);
        };
    }

    /** 由 settle ack 的原始消息类型映射到对应 consumed 进度通道。 */
    public static WalConsumedMsgType fromSettleAck(SettleAckBatchRecordCodec.MsgType msgType) {
        if (msgType == null) {
            throw new IllegalArgumentException("settle ack msgType must not be null");
        }
        return switch (msgType) {
            case CANCEL -> ORDER_CANCEL;
            case FREEZE_ACK -> ORDER_FREEZE_ACK;
        };
    }
}
