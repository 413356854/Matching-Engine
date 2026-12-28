package com.exchange.wal;

import java.nio.BufferUnderflowException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.ArrayList;
import java.util.List;

/**
 * 队列消息 WAL 批次记录（{@link WalBatchRecord}）的线格式编解码。
 *
 * <pre>
 * batch := magic:int("MWBR") | version:short(2) | typeSource:byte | flags:byte(0)
 *          | slotSource:int | sequence:long | recordCount:int
 *          | recordCount × (payloadLength:int | payload)
 * </pre>
 *
 * <p>所有多字节整数为大端。整个批次只有一个 {@code sequence}（批次序列号），批内记录不再
 * 逐条分配/存储序列号。外层 WAL 帧（见 {@link MessageWalWriter}）的 header.sequence 等于
 * {@code sequence}、eventType 为 {@link MessageWalWriter#EVENT_BATCH}，外层 CRC32C 同时
 * 覆盖批次头与全部记录。旧文件中的单条帧（eventType={@link MessageWalWriter#EVENT_MESSAGE}）
 * 不经过本编码，由 {@link MessageWalReader} 按只读兼容分支包装成单记录批次。</p>
 */
public final class MessageWalBatchCodec {

    /** "MWBR"：Message WAL Batch Record。 */
    public static final int MAGIC = 0x4D574252;
    /** 当前批次记录格式版本（v2：单批次 sequence，取消逐条记录序列号）。 */
    public static final short VERSION = 2;
    /** 固定头长度：magic(4)+version(2)+typeSource(1)+flags(1)+slotSource(4)+sequence(8)+recordCount(4)。 */
    public static final int HEADER_LENGTH = 4 + 2 + 1 + 1 + 4 + 8 + 4;
    /** 单条记录头长度：payloadLength:int。 */
    public static final int RECORD_HEADER_LENGTH = Integer.BYTES;

    private MessageWalBatchCodec() {
    }

    public static byte[] encode(WalBatchRecord batch) {
        int length = encodedLength(batch);
        byte[] bytes = new byte[length];
        writeBatch(batch, bytes, length);
        return bytes;
    }

    /** 编码所需的精确字节数（含批次头与各记录长度前缀），供复用缓冲按需扩容。 */
    public static int encodedLength(WalBatchRecord batch) {
        if (batch == null) {
            throw new IllegalArgumentException("batch must not be null");
        }
        int recordCount = batch.recordCount();
        long encodedBytes = HEADER_LENGTH;
        for (int i = 0; i < recordCount; i++) {
            encodedBytes += RECORD_HEADER_LENGTH + (long) batch.recordLength(i);
        }
        if (encodedBytes > Integer.MAX_VALUE) {
            throw new IllegalArgumentException("WAL batch too large: " + encodedBytes);
        }
        return (int) encodedBytes;
    }

    /**
     * 把批次编码进调用方复用缓冲，返回写入长度（不分配编码数组）。
     * 供每个 {@link MessageWalWriter} 在自己的同步写路径内复用同一块缓冲。
     */
    public static int encodeInto(WalBatchRecord batch, byte[] target) {
        int length = encodedLength(batch);
        if (target == null || target.length < length) {
            throw new IllegalArgumentException(
                    "WAL batch encode target too small: required=" + length
                            + (target == null ? "" : ", capacity=" + target.length));
        }
        writeBatch(batch, target, length);
        return length;
    }

    private static void writeBatch(WalBatchRecord batch, byte[] target, int length) {
        int recordCount = batch.recordCount();
        ByteBuffer out = ByteBuffer.wrap(target, 0, length).order(ByteOrder.BIG_ENDIAN);
        out.putInt(MAGIC);
        out.putShort(VERSION);
        out.put(batch.typeSource().code());
        out.put((byte) 0);
        out.putInt(batch.slotSource());
        out.putLong(batch.sequence());
        out.putInt(recordCount);
        for (int i = 0; i < recordCount; i++) {
            byte[] buffer = batch.recordBuffer(i);
            int offset = batch.recordOffset(i);
            int recordLength = batch.recordLength(i);
            out.putInt(recordLength);
            out.put(buffer, offset, recordLength);
        }
    }

    public static WalBatchRecord decode(byte[] payload) {
        if (payload == null || payload.length < HEADER_LENGTH) {
            throw new IllegalArgumentException(
                    "WAL batch record too short: "
                            + (payload == null ? 0 : payload.length));
        }
        try {
            ByteBuffer in = ByteBuffer.wrap(payload).order(ByteOrder.BIG_ENDIAN);
            int magic = in.getInt();
            short version = in.getShort();
            if (magic != MAGIC) {
                throw new IllegalArgumentException(
                        "invalid WAL batch record magic: 0x" + Integer.toHexString(magic));
            }
            if (version != VERSION) {
                throw new IllegalArgumentException(
                        "unsupported WAL batch record version: " + version);
            }
            WalBatchRecord.TypeSource typeSource =
                    WalBatchRecord.TypeSource.fromCode(in.get());
            byte flags = in.get();
            if (flags != 0) {
                throw new IllegalArgumentException(
                        "unsupported WAL batch record flags: " + flags);
            }
            int slotSource = in.getInt();
            long sequence = in.getLong();
            int recordCount = in.getInt();
            if (recordCount < 1) {
                throw new IllegalArgumentException(
                        "invalid WAL batch record count: " + recordCount);
            }
            if (recordCount > in.remaining() / RECORD_HEADER_LENGTH) {
                throw new IllegalArgumentException(
                        "invalid WAL batch record count: " + recordCount);
            }
            List<byte[]> records = new ArrayList<>(recordCount);
            for (int i = 0; i < recordCount; i++) {
                if (in.remaining() < RECORD_HEADER_LENGTH) {
                    throw new IllegalArgumentException(
                            "WAL batch record header truncated");
                }
                int length = in.getInt();
                if (length < 0 || length > in.remaining()) {
                    throw new IllegalArgumentException(
                            "invalid WAL batch record payload length: " + length);
                }
                byte[] record = new byte[length];
                in.get(record);
                records.add(record);
            }
            if (in.hasRemaining()) {
                throw new IllegalArgumentException(
                        "WAL batch record has trailing bytes: " + in.remaining());
            }
            return new WalBatchRecord(sequence, slotSource, typeSource, records);
        } catch (BufferUnderflowException e) {
            throw new IllegalArgumentException("WAL batch record truncated", e);
        }
    }

    /** 是否为当前版本的 WAL 批次记录 payload（仅检查固定魔数）。 */
    public static boolean isBatch(byte[] payload) {
        return payload != null
                && payload.length >= Integer.BYTES
                && ((payload[0] & 0xFF) << 24
                        | (payload[1] & 0xFF) << 16
                        | (payload[2] & 0xFF) << 8
                        | (payload[3] & 0xFF)) == MAGIC;
    }
}
