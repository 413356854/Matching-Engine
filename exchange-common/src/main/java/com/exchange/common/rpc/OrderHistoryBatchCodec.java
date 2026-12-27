package com.exchange.common.rpc;

import com.exchange.common.history.OrderHistoryRecord;
import com.exchange.common.history.OrderHistoryRecordPool;
import java.nio.BufferUnderflowException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.ArrayList;
import java.util.List;

/**
 * Order Slot 委托历史流的批量信封（{@code order-slot-N-history-aeron}）。
 *
 * <pre>
 * batch := magic:int("OHBT") | version:short(1) | slot:int | count:int
 *          | count × record
 * record := orderId:long | userId:long | symbolId:int | side:byte | status:byte
 *           | price:long | quantity:long | filledQuantity:long | remainingQuantity:long
 *           | createdAtMicros:long | updatedAtMicros:long
 * </pre>
 *
 * <p>每条记录定长，批次按 Order Slot 的 lane 入站批次边界产生，单批最多
 * {@value #MAX_RECORDS} 条。</p>
 */
public final class OrderHistoryBatchCodec {

    /** "OHBT"：Order History Batch Transport。 */
    public static final int MAGIC = 0x4F484254;
    public static final short VERSION = 1;
    public static final int HEADER_LENGTH = Integer.BYTES + Short.BYTES + Integer.BYTES + Integer.BYTES;
    public static final int RECORD_LENGTH = 2 * Long.BYTES + Integer.BYTES + 2 + 6 * Long.BYTES;
    public static final int MAX_RECORDS = BatchLimits.BATCH_MAX_RECORDS;

    private OrderHistoryBatchCodec() {
    }

    public record Batch(int slot, List<OrderHistoryRecord> records) {
        public Batch {
            if (slot < 0) {
                throw new IllegalArgumentException("slot must be >= 0");
            }
            if (records == null) {
                throw new IllegalArgumentException("records must not be null");
            }
            records = List.copyOf(records);
            if (records.isEmpty()) {
                throw new IllegalArgumentException("order history batch must not be empty");
            }
            if (records.size() > MAX_RECORDS) {
                throw new IllegalArgumentException(
                        "order history batch exceeds " + MAX_RECORDS + ": " + records.size());
            }
        }
    }

    public static byte[] encode(int slot, List<OrderHistoryRecord> records) {
        Batch batch = new Batch(slot, records);
        long encodedBytes = HEADER_LENGTH + (long) RECORD_LENGTH * batch.records().size();
        if (encodedBytes > Integer.MAX_VALUE) {
            throw new IllegalArgumentException("order history batch too large: " + encodedBytes);
        }
        byte[] bytes = new byte[(int) encodedBytes];
        ByteBuffer out = ByteBuffer.wrap(bytes).order(ByteOrder.BIG_ENDIAN);
        out.putInt(MAGIC);
        out.putShort(VERSION);
        out.putInt(batch.slot());
        out.putInt(batch.records().size());
        for (OrderHistoryRecord record : batch.records()) {
            if (record == null) {
                throw new IllegalArgumentException("order history record must not be null");
            }
            out.putLong(record.orderId());
            out.putLong(record.userId());
            out.putInt(record.symbolId());
            out.put(record.side());
            out.put(record.status());
            out.putLong(record.price());
            out.putLong(record.quantity());
            out.putLong(record.filledQuantity());
            out.putLong(record.remainingQuantity());
            out.putLong(record.createdAtMicros());
            out.putLong(record.updatedAtMicros());
        }
        return bytes;
    }

    public static Batch decode(byte[] payload) {
        List<OrderHistoryRecord> records = new ArrayList<>();
        int slot = decodeRecords(payload, records, null);
        return new Batch(slot, records);
    }

    /**
     * 池化解码：解码批次到调用方提供的可变列表，记录实例从 {@code pool} 复用，避免逐条分配
     * （供 history 消费端与归档回放的单线程消费循环使用）。
     *
     * <p>本方法会先清空 {@code out}；返回批次 slot。调用方在消费完 {@code out} 后必须调用
     * {@link OrderHistoryRecordPool#reset()} 归还本批记录（即使解码抛异常也应 reset，out 已清空）。</p>
     */
    public static int decodeInto(
            byte[] payload, List<OrderHistoryRecord> out, OrderHistoryRecordPool pool) {
        if (out == null) {
            throw new IllegalArgumentException("out must not be null");
        }
        if (pool == null) {
            throw new IllegalArgumentException("pool must not be null");
        }
        out.clear();
        return decodeRecords(payload, out, pool);
    }

    private static int decodeRecords(
            byte[] payload, List<OrderHistoryRecord> out, OrderHistoryRecordPool pool) {
        if (payload == null || payload.length < HEADER_LENGTH) {
            throw new IllegalArgumentException(
                    "order history batch too short: " + (payload == null ? 0 : payload.length));
        }
        try {
            ByteBuffer in = ByteBuffer.wrap(payload).order(ByteOrder.BIG_ENDIAN);
            int magic = in.getInt();
            short version = in.getShort();
            if (magic != MAGIC) {
                throw new IllegalArgumentException(
                        "invalid order history batch magic: 0x" + Integer.toHexString(magic));
            }
            if (version != VERSION) {
                throw new IllegalArgumentException(
                        "unsupported order history batch version: " + version);
            }
            int slot = in.getInt();
            if (slot < 0) {
                throw new IllegalArgumentException("invalid order history batch slot: " + slot);
            }
            int count = in.getInt();
            if (count < 1 || count > MAX_RECORDS
                    || (long) count * RECORD_LENGTH != in.remaining()) {
                throw new IllegalArgumentException(
                        "invalid order history batch record count: " + count);
            }
            for (int i = 0; i < count; i++) {
                OrderHistoryRecord record = pool == null ? new OrderHistoryRecord() : pool.acquire();
                record.set(
                        in.getLong(),
                        in.getLong(),
                        in.getInt(),
                        in.get(),
                        in.get(),
                        in.getLong(),
                        in.getLong(),
                        in.getLong(),
                        in.getLong(),
                        in.getLong(),
                        in.getLong());
                out.add(record);
            }
            if (in.hasRemaining()) {
                throw new IllegalArgumentException(
                        "order history batch has trailing bytes: " + in.remaining());
            }
            return slot;
        } catch (BufferUnderflowException e) {
            throw new IllegalArgumentException("order history batch truncated", e);
        }
    }

    /** 是否为委托历史批次信封；仅检查固定魔数。 */
    public static boolean isBatch(byte[] payload) {
        return payload != null
                && payload.length >= Integer.BYTES
                && ((payload[0] & 0xFF) << 24
                        | (payload[1] & 0xFF) << 16
                        | (payload[2] & 0xFF) << 8
                        | (payload[3] & 0xFF)) == MAGIC;
    }
}
