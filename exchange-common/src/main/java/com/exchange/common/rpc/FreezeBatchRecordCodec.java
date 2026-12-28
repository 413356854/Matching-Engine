package com.exchange.common.rpc;

import java.nio.BufferUnderflowException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;

/**
 * Order Slot insert 线程在 Account Freeze WAL 队列（{@code 3100}）上产出的 freeze 批次
 * 记录：每个 insert 入站批次无论是否产生冻结命令都要发出一条，携带该入站批次的批次序列号
 * 与消费消息数，供 {@code wal-account-consumer} 识别后回补 freeze aeron 水位
 * 平衡计数器，不路由到 Account Slot。
 *
 * <pre>
 * record := magic:int("FBRC") | version:short(1) | slot:int
 *           | sequence:long | consumedCount:int
 * </pre>
 *
 * <p>与 {@link AccountCommandBatchCodec}（"ACMB"）及单条 {@link AccountCommandCodec} 命令
 * 通过魔数/首字节区分；固定长度 {@value #LENGTH} 字节。</p>
 *
 * <p><b>重启回放：</b>正常批次必须携带实际消费消息数（≥1）；重启回放重新产出的批次记录
 * 可以使用 {@link #WATERMARK_NEUTRAL_COUNT}（0），表示不向 freeze 水位回补。WAL 对 0
 * 做无操作处理，避免回放产出把原本已扣减/已回补的水位再次增加。该值只用于回放产出，
 * 普通业务批次不得使用。</p>
 */
public final class FreezeBatchRecordCodec {

    /** "FBRC"：Freeze Batch Record Codec。 */
    public static final int MAGIC = 0x46425243;
    /** 当前版本。 */
    public static final short VERSION = 1;
    /** 固定长度：magic | version | slot | sequence | consumedCount。 */
    public static final int LENGTH = 4 + 2 + 4 + 8 + 4;
    /** 重启回放产出使用的水位中性计数：WAL 消费时不回补 freeze 水位。 */
    public static final int WATERMARK_NEUTRAL_COUNT = 0;

    /** 一条 freeze 批次记录：目标 Order Slot、本批批次序列号与消费消息数。 */
    public record Record(int slot, long sequence, int consumedCount) {
        public Record {
            if (slot < 0) {
                throw new IllegalArgumentException("slot must be >= 0: " + slot);
            }
            if (sequence < 0L) {
                throw new IllegalArgumentException("sequence must be >= 0: " + sequence);
            }
            if (consumedCount < WATERMARK_NEUTRAL_COUNT) {
                throw new IllegalArgumentException(
                        "consumedCount must be >= 0: " + consumedCount);
            }
        }
    }

    private FreezeBatchRecordCodec() {
    }

    public static byte[] encode(int slot, long sequence, int consumedCount) {
        Record record = new Record(slot, sequence, consumedCount);
        byte[] bytes = new byte[LENGTH];
        ByteBuffer out = ByteBuffer.wrap(bytes).order(ByteOrder.BIG_ENDIAN);
        out.putInt(MAGIC);
        out.putShort(VERSION);
        out.putInt(record.slot());
        out.putLong(record.sequence());
        out.putInt(record.consumedCount());
        return bytes;
    }

    public static Record decode(byte[] payload) {
        return decode(payload, payload == null ? 0 : payload.length);
    }

    /** 长度感知版本：只读取 {@code payload[0, length)}（复用缓冲尾部内容忽略）。 */
    public static Record decode(byte[] payload, int length) {
        if (payload == null || length < LENGTH || length > payload.length) {
            throw new IllegalArgumentException(
                    "freeze batch record too short: " + (payload == null ? 0 : length));
        }
        try {
            ByteBuffer in = ByteBuffer.wrap(payload, 0, length).order(ByteOrder.BIG_ENDIAN);
            int magic = in.getInt();
            short version = in.getShort();
            if (magic != MAGIC) {
                throw new IllegalArgumentException(
                        "invalid freeze batch record magic: 0x" + Integer.toHexString(magic));
            }
            if (version != VERSION) {
                throw new IllegalArgumentException(
                        "unsupported freeze batch record version: " + version);
            }
            int slot = in.getInt();
            long sequence = in.getLong();
            int consumedCount = in.getInt();
            if (in.hasRemaining()) {
                throw new IllegalArgumentException(
                        "freeze batch record has trailing bytes: " + in.remaining());
            }
            return new Record(slot, sequence, consumedCount);
        } catch (BufferUnderflowException e) {
            throw new IllegalArgumentException("freeze batch record truncated", e);
        }
    }

    /** 是否为 freeze 批次记录；只检查魔数（前 4 字节），不校验版本与长度。 */
    public static boolean isRecord(byte[] payload) {
        return isRecord(payload, payload == null ? 0 : payload.length);
    }

    /** 长度感知版本：只检查 {@code payload[0, length)} 的固定魔数。 */
    public static boolean isRecord(byte[] payload, int length) {
        return payload != null
                && length >= Integer.BYTES
                && length <= payload.length
                && ((payload[0] & 0xFF) << 24
                        | (payload[1] & 0xFF) << 16
                        | (payload[2] & 0xFF) << 8
                        | (payload[3] & 0xFF)) == MAGIC;
    }
}
