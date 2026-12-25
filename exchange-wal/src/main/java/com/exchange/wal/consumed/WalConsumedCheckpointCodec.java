package com.exchange.wal.consumed;

import com.exchange.wal.MessageWalKind;
import com.exchange.wal.WalBatchRecord;
import java.nio.BufferUnderflowException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.ArrayList;
import java.util.List;
import java.util.zip.CRC32C;

/**
 * 旧版 WCCP 线格式，仅用于升级基线读取；运行时不再写入。
 *
 * {@code consumed} 检查点文件格式（大端）：
 *
 * <pre>
 * magic:int("WCCP") | version:short(1) | walKind:byte | flags:byte(0)
 *   | slotSource:int | fromSequence:long | toSequence:long
 *   | triggerMsgType:byte | progressCount:int
 *   | progressCount × (slotSource:int | msgType:byte | sequence:long)
 *   | [v2 only, ACCOUNT] accountAppliedSeq:long | orderAppliedCount:int
 *   |   orderAppliedCount × (orderSlot:int | orderInsertAppliedSeq:long
 *                           | orderUpdateAppliedSeq:long)
 *   | crc32c:int(4，覆盖前面全部字节)
 * </pre>
 *
 * <p>{@code walKind}：1=ORDER、2=ACCOUNT；{@code msgType} 为
 * {@link WalBatchRecord.TypeSource#code()}。文件不是 WAL 数据文件，校验失败按
 * {@link com.exchange.wal.WalCorruptionException} 报告。</p>
 */
@Deprecated
public final class WalConsumedCheckpointCodec {

    /** "WCCP"：Wal Consumed CheckPoint。 */
    public static final int MAGIC = 0x57434350;
    public static final short VERSION = 1;
    public static final short APPLIED_VERSION = 2;
    public static final int HEADER_LENGTH = 4 + 2 + 1 + 1 + 4 + 8 + 8 + 1 + 4;
    public static final int PROGRESS_LENGTH = 4 + 1 + 8;
    public static final int APPLIED_ENTRY_LENGTH = 4 + 8 + 8;
    public static final int CRC_LENGTH = Integer.BYTES;
    /** 防御性上限：正常拓扑只有几十条通道。 */
    public static final int MAX_PROGRESS_ENTRIES = 100_000;

    private WalConsumedCheckpointCodec() {
    }

    public static byte[] encode(WalConsumedCheckpoint checkpoint) {
        if (checkpoint == null) {
            throw new IllegalArgumentException("checkpoint must not be null");
        }
        List<WalConsumedProgress> progress = checkpoint.progress();
        if (progress.size() > MAX_PROGRESS_ENTRIES) {
            throw new IllegalArgumentException(
                    "too many consumed progress entries: " + progress.size());
        }
        WalAccountAppliedSnapshot applied = checkpoint.accountApplied();
        boolean withApplied = !applied.equals(WalAccountAppliedSnapshot.EMPTY);
        int length = HEADER_LENGTH + progress.size() * PROGRESS_LENGTH + CRC_LENGTH
                + (withApplied
                        ? Long.BYTES + Integer.BYTES
                                + applied.orderApplied().size() * APPLIED_ENTRY_LENGTH
                        : 0);
        byte[] bytes = new byte[length];
        ByteBuffer out = ByteBuffer.wrap(bytes).order(ByteOrder.BIG_ENDIAN);
        out.putInt(MAGIC);
        out.putShort(withApplied ? APPLIED_VERSION : VERSION);
        out.put(kindCode(checkpoint.walKind()));
        out.put((byte) 0);
        out.putInt(checkpoint.slotSource());
        out.putLong(checkpoint.fromSequence());
        out.putLong(checkpoint.toSequence());
        out.put(checkpoint.triggerMsgType().code());
        out.putInt(progress.size());
        for (WalConsumedProgress entry : progress) {
            out.putInt(entry.slotSource());
            out.put(entry.msgType().code());
            out.putLong(entry.sequence());
        }
        if (withApplied) {
            out.putLong(applied.accountAppliedSeq());
            out.putInt(applied.orderApplied().size());
            for (WalOrderAppliedProgress entry : applied.orderApplied()) {
                out.putInt(entry.orderSlot());
                out.putLong(entry.orderInsertAppliedSeq());
                out.putLong(entry.orderUpdateAppliedSeq());
            }
        }
        CRC32C crc32c = new CRC32C();
        crc32c.update(bytes, 0, length - CRC_LENGTH);
        out.putInt((int) crc32c.getValue());
        return bytes;
    }

    public static WalConsumedCheckpoint decode(byte[] payload) {
        if (payload == null
                || payload.length < HEADER_LENGTH + PROGRESS_LENGTH + CRC_LENGTH) {
            throw new IllegalArgumentException(
                    "WAL consumed checkpoint too short: "
                            + (payload == null ? 0 : payload.length));
        }
        try {
            ByteBuffer in = ByteBuffer.wrap(payload).order(ByteOrder.BIG_ENDIAN);
            int magic = in.getInt();
            if (magic != MAGIC) {
                throw new IllegalArgumentException(
                        "invalid WAL consumed checkpoint magic: 0x"
                                + Integer.toHexString(magic));
            }
            short version = in.getShort();
            if (version != VERSION && version != APPLIED_VERSION) {
                throw new IllegalArgumentException(
                        "unsupported WAL consumed checkpoint version: " + version);
            }
            MessageWalKind walKind = kindFromCode(in.get());
            byte flags = in.get();
            if (flags != 0) {
                throw new IllegalArgumentException(
                        "unsupported WAL consumed checkpoint flags: " + flags);
            }
            int slotSource = in.getInt();
            long fromSequence = in.getLong();
            long toSequence = in.getLong();
            WalBatchRecord.TypeSource triggerMsgType =
                    WalBatchRecord.TypeSource.fromCode(in.get());
            int progressCount = in.getInt();
            if (progressCount < 1 || progressCount > MAX_PROGRESS_ENTRIES) {
                throw new IllegalArgumentException(
                        "invalid WAL consumed checkpoint progress count: " + progressCount);
            }
            if (version == VERSION) {
                long expectedLength = (long) HEADER_LENGTH
                        + (long) progressCount * PROGRESS_LENGTH + CRC_LENGTH;
                if (expectedLength != payload.length) {
                    throw new IllegalArgumentException(
                            "invalid WAL consumed checkpoint length: expected=" + expectedLength
                                    + " actual=" + payload.length);
                }
            }
            List<WalConsumedProgress> progress = new ArrayList<>(progressCount);
            for (int i = 0; i < progressCount; i++) {
                int entrySlot = in.getInt();
                WalConsumedMsgType msgType = WalConsumedMsgType.fromCode(in.get());
                long sequence = in.getLong();
                progress.add(new WalConsumedProgress(entrySlot, msgType, sequence));
            }
            WalAccountAppliedSnapshot applied = WalAccountAppliedSnapshot.EMPTY;
            if (version == APPLIED_VERSION) {
                if (walKind != MessageWalKind.ACCOUNT) {
                    throw new IllegalArgumentException(
                            "account applied checkpoint requires ACCOUNT walKind");
                }
                if (in.remaining() < Long.BYTES + Integer.BYTES + CRC_LENGTH) {
                    throw new IllegalArgumentException(
                            "WAL consumed applied checkpoint truncated");
                }
                long accountAppliedSeq = in.getLong();
                int appliedCount = in.getInt();
                if (appliedCount < 0
                        || appliedCount > MAX_PROGRESS_ENTRIES
                        || (long) appliedCount * APPLIED_ENTRY_LENGTH
                                + CRC_LENGTH != in.remaining()) {
                    throw new IllegalArgumentException(
                            "invalid WAL consumed applied checkpoint length: "
                                    + "count=" + appliedCount + " remaining=" + in.remaining());
                }
                List<WalOrderAppliedProgress> orderApplied =
                        new ArrayList<>(appliedCount);
                for (int i = 0; i < appliedCount; i++) {
                    orderApplied.add(new WalOrderAppliedProgress(
                            in.getInt(), in.getLong(), in.getLong()));
                }
                applied = new WalAccountAppliedSnapshot(accountAppliedSeq, orderApplied);
            }
            if (in.remaining() != CRC_LENGTH) {
                throw new IllegalArgumentException(
                        "invalid WAL consumed checkpoint length: remaining="
                                + in.remaining());
            }
            int expectedCrc = in.getInt();
            CRC32C crc32c = new CRC32C();
            crc32c.update(payload, 0, payload.length - CRC_LENGTH);
            int actualCrc = (int) crc32c.getValue();
            if (expectedCrc != actualCrc) {
                throw new IllegalArgumentException(
                        "WAL consumed checkpoint CRC mismatch: expected=0x"
                                + Integer.toHexString(expectedCrc)
                                + " actual=0x" + Integer.toHexString(actualCrc));
            }
            return new WalConsumedCheckpoint(
                    walKind, slotSource, fromSequence, toSequence,
                    triggerMsgType, progress, applied);
        } catch (BufferUnderflowException e) {
            throw new IllegalArgumentException("WAL consumed checkpoint truncated", e);
        }
    }

    private static byte kindCode(MessageWalKind kind) {
        if (kind == null) {
            throw new IllegalArgumentException("walKind must not be null");
        }
        return switch (kind) {
            case ORDER -> 1;
            case ACCOUNT -> 2;
        };
    }

    private static MessageWalKind kindFromCode(byte code) {
        return switch (code) {
            case 1 -> MessageWalKind.ORDER;
            case 2 -> MessageWalKind.ACCOUNT;
            default -> throw new IllegalArgumentException(
                    "invalid WAL consumed checkpoint kind: " + code);
        };
    }
}
