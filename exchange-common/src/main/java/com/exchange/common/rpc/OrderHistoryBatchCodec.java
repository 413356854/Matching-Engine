package com.exchange.common.rpc;

import com.exchange.common.history.OrderHistoryRecord;
import com.exchange.common.history.OrderHistoryRecordPool;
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
    /** 单帧最大信封字节数（{@code HEADER_LENGTH + MAX_RECORDS × RECORD_LENGTH}）。 */
    public static final int MAX_ENVELOPE_LENGTH = HEADER_LENGTH + MAX_RECORDS * RECORD_LENGTH;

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

    /** 单条记录数对应的信封字节数。 */
    public static int encodedLength(int recordCount) {
        return HEADER_LENGTH + RECORD_LENGTH * recordCount;
    }

    public static byte[] encode(int slot, List<OrderHistoryRecord> records) {
        Batch batch = new Batch(slot, records);
        byte[] bytes = new byte[encodedLength(batch.records().size())];
        encode(slot, batch.records(), 0, batch.records().size(), bytes);
        return bytes;
    }

    /**
     * 直接把 {@code records[from, to)} 编码到调用方复用缓冲区（不产生中间数组、不做列表拷贝），
     * 字节与 {@link #encode(int, List)} 完全一致；返回写入长度。
     */
    public static int encode(
            int slot,
            List<OrderHistoryRecord> records,
            int from,
            int to,
            byte[] target) {
        if (slot < 0) {
            throw new IllegalArgumentException("slot must be >= 0");
        }
        if (records == null) {
            throw new IllegalArgumentException("records must not be null");
        }
        int count = to - from;
        if (count <= 0 || from < 0 || to > records.size()) {
            throw new IllegalArgumentException(
                    "invalid order history batch range: from=" + from
                            + " to=" + to + " size=" + records.size());
        }
        if (count > MAX_RECORDS) {
            throw new IllegalArgumentException(
                    "order history batch exceeds " + MAX_RECORDS + ": " + count);
        }
        int length = encodedLength(count);
        if (target == null || target.length < length) {
            throw new IllegalArgumentException(
                    "order history encode buffer too small: need=" + length
                            + " available=" + (target == null ? 0 : target.length));
        }
        int p = 0;
        BigEndianBytes.putInt(target, p, MAGIC);
        p += Integer.BYTES;
        BigEndianBytes.putShort(target, p, VERSION);
        p += Short.BYTES;
        BigEndianBytes.putInt(target, p, slot);
        p += Integer.BYTES;
        BigEndianBytes.putInt(target, p, count);
        p += Integer.BYTES;
        for (int i = from; i < to; i++) {
            OrderHistoryRecord record = records.get(i);
            if (record == null) {
                throw new IllegalArgumentException("order history record must not be null");
            }
            BigEndianBytes.putLong(target, p, record.orderId());
            p += Long.BYTES;
            BigEndianBytes.putLong(target, p, record.userId());
            p += Long.BYTES;
            BigEndianBytes.putInt(target, p, record.symbolId());
            p += Integer.BYTES;
            target[p++] = record.side();
            target[p++] = record.status();
            BigEndianBytes.putLong(target, p, record.price());
            p += Long.BYTES;
            BigEndianBytes.putLong(target, p, record.quantity());
            p += Long.BYTES;
            BigEndianBytes.putLong(target, p, record.filledQuantity());
            p += Long.BYTES;
            BigEndianBytes.putLong(target, p, record.remainingQuantity());
            p += Long.BYTES;
            BigEndianBytes.putLong(target, p, record.createdAtMicros());
            p += Long.BYTES;
            BigEndianBytes.putLong(target, p, record.updatedAtMicros());
            p += Long.BYTES;
        }
        return length;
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
        int p = 0;
        int magic = BigEndianBytes.getInt(payload, p);
        p += Integer.BYTES;
        short version = BigEndianBytes.getShort(payload, p);
        p += Short.BYTES;
        if (magic != MAGIC) {
            throw new IllegalArgumentException(
                    "invalid order history batch magic: 0x" + Integer.toHexString(magic));
        }
        if (version != VERSION) {
            throw new IllegalArgumentException(
                    "unsupported order history batch version: " + version);
        }
        int slot = BigEndianBytes.getInt(payload, p);
        p += Integer.BYTES;
        if (slot < 0) {
            throw new IllegalArgumentException("invalid order history batch slot: " + slot);
        }
        int count = BigEndianBytes.getInt(payload, p);
        p += Integer.BYTES;
        if (count < 1 || count > MAX_RECORDS
                || (long) count * RECORD_LENGTH != payload.length - p) {
            throw new IllegalArgumentException(
                    "invalid order history batch record count: " + count);
        }
        for (int i = 0; i < count; i++) {
            long orderId = BigEndianBytes.getLong(payload, p);
            p += Long.BYTES;
            long userId = BigEndianBytes.getLong(payload, p);
            p += Long.BYTES;
            int symbolId = BigEndianBytes.getInt(payload, p);
            p += Integer.BYTES;
            byte side = payload[p++];
            byte status = payload[p++];
            long price = BigEndianBytes.getLong(payload, p);
            p += Long.BYTES;
            long quantity = BigEndianBytes.getLong(payload, p);
            p += Long.BYTES;
            long filledQuantity = BigEndianBytes.getLong(payload, p);
            p += Long.BYTES;
            long remainingQuantity = BigEndianBytes.getLong(payload, p);
            p += Long.BYTES;
            long createdAtMicros = BigEndianBytes.getLong(payload, p);
            p += Long.BYTES;
            long updatedAtMicros = BigEndianBytes.getLong(payload, p);
            p += Long.BYTES;
            OrderHistoryRecord record = pool == null
                    ? new OrderHistoryRecord() : pool.acquire();
            record.set(
                    orderId, userId, symbolId, side, status,
                    price, quantity, filledQuantity, remainingQuantity,
                    createdAtMicros, updatedAtMicros);
            out.add(record);
        }
        if (p != payload.length) {
            throw new IllegalArgumentException(
                    "order history batch has trailing bytes: " + (payload.length - p));
        }
        return slot;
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
