package com.exchange.wal.consumed;

import java.nio.BufferUnderflowException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.zip.CRC32C;

/**
 * 旧版 WCLT 快照格式，仅用于升级基线读取；运行时不再写入。
 *
 * 固定名 {@code consumed.latest} 快照的线格式（大端）：
 *
 * <pre>
 * magic:int("WCLT") | version:short(1) | flags:short(0) | count:int
 *   | count × (slotSource:int | msgType:byte | sequence:long)
 *   | crc32c:int(4，覆盖前面全部字节)
 * </pre>
 *
 * <p>这是一份“当前全部 consumed 实时变量”的覆盖写快照，不绑定某个 WAL 文件区间；
 * 由 {@link WalConsumedTracker} 每秒收到一个快照事件后写入，以及关闭时补写一次。
 * 主要用于没有主 WAL 文件的 settle ack 进度，也同时包含普通批次通道进度。</p>
 */
@Deprecated
public final class WalConsumedSnapshotCodec {

    /** "WCLT"：Wal Consumed LaTest snapshot。 */
    public static final int MAGIC = 0x57434C54;
    public static final short VERSION = 1;
    public static final int HEADER_LENGTH = 4 + 2 + 2 + 4;
    public static final int ENTRY_LENGTH = Integer.BYTES + 1 + Long.BYTES;
    public static final int CRC_LENGTH = Integer.BYTES;
    public static final int MAX_ENTRIES = 100_000;

    private WalConsumedSnapshotCodec() {
    }

    public static byte[] encode(List<WalConsumedProgress> progress) {
        if (progress == null || progress.size() > MAX_ENTRIES) {
            throw new IllegalArgumentException(
                    "invalid consumed snapshot progress count: "
                            + (progress == null ? 0 : progress.size()));
        }
        long lengthLong = (long) HEADER_LENGTH
                + (long) progress.size() * ENTRY_LENGTH + CRC_LENGTH;
        if (lengthLong > Integer.MAX_VALUE) {
            throw new IllegalArgumentException(
                    "WAL consumed snapshot too large: " + lengthLong);
        }
        byte[] bytes = new byte[(int) lengthLong];
        ByteBuffer out = ByteBuffer.wrap(bytes).order(ByteOrder.BIG_ENDIAN);
        out.putInt(MAGIC);
        out.putShort(VERSION);
        out.putShort((short) 0);
        out.putInt(progress.size());
        Set<Channel> seen = new HashSet<>();
        for (WalConsumedProgress item : progress) {
            if (item == null) {
                throw new IllegalArgumentException("consumed snapshot entry must not be null");
            }
            if (!seen.add(new Channel(item.slotSource(), item.msgType()))) {
                throw new IllegalArgumentException(
                        "duplicate consumed snapshot channel: slotSource="
                                + item.slotSource() + " msgType=" + item.msgType());
            }
            out.putInt(item.slotSource());
            out.put(item.msgType().code());
            out.putLong(item.sequence());
        }
        CRC32C crc32c = new CRC32C();
        crc32c.update(bytes, 0, bytes.length - CRC_LENGTH);
        out.putInt((int) crc32c.getValue());
        return bytes;
    }

    public static List<WalConsumedProgress> decode(byte[] payload) {
        if (payload == null
                || payload.length < HEADER_LENGTH + CRC_LENGTH) {
            throw new IllegalArgumentException(
                    "WAL consumed snapshot too short: "
                            + (payload == null ? 0 : payload.length));
        }
        try {
            ByteBuffer in = ByteBuffer.wrap(payload).order(ByteOrder.BIG_ENDIAN);
            int magic = in.getInt();
            if (magic != MAGIC) {
                throw new IllegalArgumentException(
                        "invalid WAL consumed snapshot magic: 0x"
                                + Integer.toHexString(magic));
            }
            short version = in.getShort();
            if (version != VERSION) {
                throw new IllegalArgumentException(
                        "unsupported WAL consumed snapshot version: " + version);
            }
            short flags = in.getShort();
            if (flags != 0) {
                throw new IllegalArgumentException(
                        "unsupported WAL consumed snapshot flags: " + flags);
            }
            int count = in.getInt();
            if (count < 0 || count > MAX_ENTRIES) {
                throw new IllegalArgumentException(
                        "invalid WAL consumed snapshot count: " + count);
            }
            long expectedLength = (long) HEADER_LENGTH
                    + (long) count * ENTRY_LENGTH + CRC_LENGTH;
            if (expectedLength != payload.length) {
                throw new IllegalArgumentException(
                        "invalid WAL consumed snapshot length: expected=" + expectedLength
                                + " actual=" + payload.length);
            }
            List<WalConsumedProgress> progress = new ArrayList<>(count);
            Set<Channel> seen = new HashSet<>();
            for (int i = 0; i < count; i++) {
                int slotSource = in.getInt();
                WalConsumedMsgType msgType = WalConsumedMsgType.fromCode(in.get());
                long sequence = in.getLong();
                WalConsumedProgress item =
                        new WalConsumedProgress(slotSource, msgType, sequence);
                if (!seen.add(new Channel(item.slotSource(), item.msgType()))) {
                    throw new IllegalArgumentException(
                            "duplicate WAL consumed snapshot channel: slotSource="
                                    + item.slotSource() + " msgType=" + item.msgType());
                }
                progress.add(item);
            }
            int expectedCrc = in.getInt();
            CRC32C crc32c = new CRC32C();
            crc32c.update(payload, 0, payload.length - CRC_LENGTH);
            int actualCrc = (int) crc32c.getValue();
            if (expectedCrc != actualCrc) {
                throw new IllegalArgumentException(
                        "WAL consumed snapshot CRC mismatch: expected=0x"
                                + Integer.toHexString(expectedCrc)
                                + " actual=0x" + Integer.toHexString(actualCrc));
            }
            progress.sort(WalConsumedProgress.ORDER);
            return List.copyOf(progress);
        } catch (BufferUnderflowException e) {
            throw new IllegalArgumentException("WAL consumed snapshot truncated", e);
        }
    }

    private record Channel(int slotSource, WalConsumedMsgType msgType) {
    }
}
