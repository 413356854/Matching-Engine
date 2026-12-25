package com.exchange.common.rpc;

import java.nio.BufferUnderflowException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.List;

/**
 * Account Slot Worker 在 Order Freeze-Ack WAL 队列（{@code 3001}）上产出的 freeze-ack
 * 批次记录：每个入站 {@link SlotWalEnvelope} 批次处理结束后无论是否产生 FREEZE_ACK 消息
 * 都要发出一条，携带该批次的批次序列号与消费消息数，供 {@code wal-order-consumer}
 * 识别后释放 freeze-ack 水位平衡计数器，不作为冻结回执路由到 Order Slot。
 *
 * <pre>
 * record v1 := magic:int("FARC") | version:short(1) | slot:int
 *           | sequence:long | consumedCount:int
 * record v2 := magic:int("FARC") | version:short(2) | slot:int | sequence:long
 *           | consumedCount:int | appliedCount:int
 *           | appliedCount × (orderSlot:int | orderInsertAppliedSeq:long
 *                            | orderUpdateAppliedSeq:long)
 * </pre>
 *
 * <p>与 {@link OrderIngressCodec} 的按类型字节开头的消息通过魔数区分；固定长度
 * {@value #LENGTH} 字节。</p>
 *
 * <p><b>重启回放：</b>正常批次必须携带实际消费消息数（≥1）；重启回放重新产出的批次记录
 * 可以使用 {@link #WATERMARK_NEUTRAL_COUNT}（0），表示不向 freeze-ack 水位回补。WAL
 * 对 0 做无操作处理，避免回放产出把原本已扣减/已回补的水位再次增加。该值只用于回放
 * 产出，普通业务批次不得使用。</p>
 */
public final class FreezeAckBatchRecordCodec {

    /** "FARC"：Freeze-Ack Batch Record Codec。 */
    public static final int MAGIC = 0x46415243;
    /** 当前版本。 */
    public static final short VERSION = 1;
    /** 带每个 Order 来源 lane applied 水位的版本。 */
    public static final short APPLIED_VERSION = 2;
    /** 固定长度：magic | version | slot | sequence | consumedCount。 */
    public static final int LENGTH = 4 + 2 + 4 + 8 + 4;
    /** 单个 applied 条目长度：orderSlot | insertAppliedSeq | updateAppliedSeq。 */
    public static final int APPLIED_ENTRY_LENGTH = Integer.BYTES + Long.BYTES + Long.BYTES;
    /** 重启回放产出使用的水位中性计数：WAL 消费时不回补 freeze-ack 水位。 */
    public static final int WATERMARK_NEUTRAL_COUNT = 0;

    /** 某个 Order Slot 的 insert/update 来源批次 applied 水位。 */
    public record OrderApplied(
            int orderSlot, long orderInsertAppliedSeq, long orderUpdateAppliedSeq) {
        public OrderApplied {
            if (orderSlot < 0) {
                throw new IllegalArgumentException("orderSlot must be >= 0: " + orderSlot);
            }
            if (orderInsertAppliedSeq < 0L || orderUpdateAppliedSeq < 0L) {
                throw new IllegalArgumentException(
                        "applied sequences must be >= 0: "
                                + orderInsertAppliedSeq + "/" + orderUpdateAppliedSeq);
            }
        }
    }

    /**
     * 一条 freeze-ack 批次记录：Account Slot、本批批次序列号、消费消息数与该 Account Slot
     * 当前独立的 Order insert/update applied 水位。v1 记录的 orderApplied 为空。
     */
    public record Record(
            int slot, long sequence, int consumedCount, List<OrderApplied> orderApplied) {
        public Record(int slot, long sequence, int consumedCount) {
            this(slot, sequence, consumedCount, List.of());
        }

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
            if (orderApplied == null) {
                throw new IllegalArgumentException("orderApplied must not be null");
            }
            orderApplied = List.copyOf(orderApplied);
            if (orderApplied.stream().anyMatch(java.util.Objects::isNull)) {
                throw new IllegalArgumentException("orderApplied must not contain null");
            }
        }
    }

    private FreezeAckBatchRecordCodec() {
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

    /** 编码带独立 applied 水位的 v2 记录；空列表保持旧 v1 线格式。 */
    public static byte[] encode(
            int slot, long sequence, int consumedCount, List<OrderApplied> orderApplied) {
        Record record = new Record(slot, sequence, consumedCount, orderApplied);
        if (record.orderApplied().isEmpty()) {
            return encode(slot, sequence, consumedCount);
        }
        byte[] bytes = new byte[LENGTH + Integer.BYTES
                + record.orderApplied().size() * APPLIED_ENTRY_LENGTH];
        ByteBuffer out = ByteBuffer.wrap(bytes).order(ByteOrder.BIG_ENDIAN);
        out.putInt(MAGIC);
        out.putShort(APPLIED_VERSION);
        out.putInt(record.slot());
        out.putLong(record.sequence());
        out.putInt(record.consumedCount());
        out.putInt(record.orderApplied().size());
        for (OrderApplied applied : record.orderApplied()) {
            out.putInt(applied.orderSlot());
            out.putLong(applied.orderInsertAppliedSeq());
            out.putLong(applied.orderUpdateAppliedSeq());
        }
        return bytes;
    }

    public static Record decode(byte[] payload) {
        if (payload == null || payload.length < LENGTH) {
            throw new IllegalArgumentException(
                    "freeze-ack batch record too short: "
                            + (payload == null ? 0 : payload.length));
        }
        try {
            ByteBuffer in = ByteBuffer.wrap(payload).order(ByteOrder.BIG_ENDIAN);
            int magic = in.getInt();
            short version = in.getShort();
            if (magic != MAGIC) {
                throw new IllegalArgumentException(
                        "invalid freeze-ack batch record magic: 0x"
                                + Integer.toHexString(magic));
            }
            if (version != VERSION && version != APPLIED_VERSION) {
                throw new IllegalArgumentException(
                        "unsupported freeze-ack batch record version: " + version);
            }
            int slot = in.getInt();
            long sequence = in.getLong();
            int consumedCount = in.getInt();
            List<OrderApplied> orderApplied = List.of();
            if (version == APPLIED_VERSION) {
                if (!in.hasRemaining() || in.remaining() < Integer.BYTES) {
                    throw new IllegalArgumentException(
                            "freeze-ack batch applied header truncated");
                }
                int appliedCount = in.getInt();
                if (appliedCount < 0
                        || appliedCount > in.remaining() / APPLIED_ENTRY_LENGTH) {
                    throw new IllegalArgumentException(
                            "invalid freeze-ack batch applied count: " + appliedCount);
                }
                java.util.ArrayList<OrderApplied> applied = new java.util.ArrayList<>(appliedCount);
                for (int i = 0; i < appliedCount; i++) {
                    applied.add(new OrderApplied(
                            in.getInt(), in.getLong(), in.getLong()));
                }
                orderApplied = applied;
            }
            if (in.hasRemaining()) {
                throw new IllegalArgumentException(
                        "freeze-ack batch record has trailing bytes: " + in.remaining());
            }
            return new Record(slot, sequence, consumedCount, orderApplied);
        } catch (BufferUnderflowException e) {
            throw new IllegalArgumentException("freeze-ack batch record truncated", e);
        }
    }

    /** 是否为 freeze-ack 批次记录；只检查魔数（前 4 字节），不校验版本与长度。 */
    public static boolean isRecord(byte[] payload) {
        return payload != null
                && payload.length >= Integer.BYTES
                && ((payload[0] & 0xFF) << 24
                        | (payload[1] & 0xFF) << 16
                        | (payload[2] & 0xFF) << 8
                        | (payload[3] & 0xFF)) == MAGIC;
    }
}
