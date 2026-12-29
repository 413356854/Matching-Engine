package com.exchange.common.rpc;

import com.exchange.common.history.TradeHistoryRecord;
import com.exchange.common.history.TradeHistoryRecordPool;
import java.util.ArrayList;
import java.util.List;

/**
 * Order Slot 成交历史流的批量信封（{@code order-slot-N-trade-aeron}）。
 *
 * <pre>
 * batch := magic:int("THBT") | version:short(1) | slot:int | count:int
 *          | count × record
 * record := tradeId:long | symbolId:int | price:long | quantity:long | amount:long
 *           | takerOrderId:long | makerOrderId:long | takerSide:byte
 *           | executedAtMicros:long
 * </pre>
 *
 * <p>每条记录对应一次撮合成交，单批最多 {@value #MAX_RECORDS} 条。</p>
 */
public final class TradeHistoryBatchCodec {

    /** "THBT"：Trade History Batch Transport。 */
    public static final int MAGIC = 0x54484254;
    public static final short VERSION = 1;
    public static final int HEADER_LENGTH = Integer.BYTES + Short.BYTES + Integer.BYTES + Integer.BYTES;
    public static final int RECORD_LENGTH = 7 * Long.BYTES + Integer.BYTES + 1;
    public static final int MAX_RECORDS = BatchLimits.BATCH_MAX_RECORDS;
    /** 单帧最大信封字节数（{@code HEADER_LENGTH + MAX_RECORDS × RECORD_LENGTH}）。 */
    public static final int MAX_ENVELOPE_LENGTH = HEADER_LENGTH + MAX_RECORDS * RECORD_LENGTH;

    private TradeHistoryBatchCodec() {
    }

    public record Batch(int slot, List<TradeHistoryRecord> records) {
        public Batch {
            if (slot < 0) {
                throw new IllegalArgumentException("slot must be >= 0");
            }
            if (records == null) {
                throw new IllegalArgumentException("records must not be null");
            }
            records = List.copyOf(records);
            if (records.isEmpty()) {
                throw new IllegalArgumentException("trade history batch must not be empty");
            }
            if (records.size() > MAX_RECORDS) {
                throw new IllegalArgumentException(
                        "trade history batch exceeds " + MAX_RECORDS + ": " + records.size());
            }
        }
    }

    /** 单条记录数对应的信封字节数。 */
    public static int encodedLength(int recordCount) {
        return HEADER_LENGTH + RECORD_LENGTH * recordCount;
    }

    public static byte[] encode(int slot, List<TradeHistoryRecord> records) {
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
            List<TradeHistoryRecord> records,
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
                    "invalid trade history batch range: from=" + from
                            + " to=" + to + " size=" + records.size());
        }
        if (count > MAX_RECORDS) {
            throw new IllegalArgumentException(
                    "trade history batch exceeds " + MAX_RECORDS + ": " + count);
        }
        int length = encodedLength(count);
        if (target == null || target.length < length) {
            throw new IllegalArgumentException(
                    "trade history encode buffer too small: need=" + length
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
            TradeHistoryRecord record = records.get(i);
            if (record == null) {
                throw new IllegalArgumentException("trade history record must not be null");
            }
            BigEndianBytes.putLong(target, p, record.tradeId());
            p += Long.BYTES;
            BigEndianBytes.putInt(target, p, record.symbolId());
            p += Integer.BYTES;
            BigEndianBytes.putLong(target, p, record.price());
            p += Long.BYTES;
            BigEndianBytes.putLong(target, p, record.quantity());
            p += Long.BYTES;
            BigEndianBytes.putLong(target, p, record.amount());
            p += Long.BYTES;
            BigEndianBytes.putLong(target, p, record.takerOrderId());
            p += Long.BYTES;
            BigEndianBytes.putLong(target, p, record.makerOrderId());
            p += Long.BYTES;
            target[p++] = record.takerSide();
            BigEndianBytes.putLong(target, p, record.executedAtMicros());
            p += Long.BYTES;
        }
        return length;
    }

    public static Batch decode(byte[] payload) {
        List<TradeHistoryRecord> records = new ArrayList<>();
        int slot = decodeRecords(payload, payload == null ? 0 : payload.length, records, null);
        return new Batch(slot, records);
    }

    /**
     * 池化解码：解码批次到调用方提供的可变列表，记录实例从 {@code pool} 复用，避免逐条分配
     * （供 history 消费端、归档回放与 marketdata 成交消费端的单线程消费循环使用）。
     *
     * <p>本方法会先清空 {@code out}；返回批次 slot。调用方在消费完 {@code out} 后必须调用
     * {@link TradeHistoryRecordPool#reset()} 归还本批记录（即使解码抛异常也应 reset，out 已清空）。</p>
     */
    public static int decodeInto(
            byte[] payload, List<TradeHistoryRecord> out, TradeHistoryRecordPool pool) {
        return decodeInto(payload, payload == null ? 0 : payload.length, out, pool);
    }

    /**
     * 同 {@link #decodeInto(byte[], List, TradeHistoryRecordPool)}，但只解码
     * {@code payload[0, length)}：供消费端把 payload 拷入长度固定的复用缓冲后按实际长度解码
     * （缓冲尾部残留内容被忽略）。
     */
    public static int decodeInto(
            byte[] payload, int length, List<TradeHistoryRecord> out,
            TradeHistoryRecordPool pool) {
        if (out == null) {
            throw new IllegalArgumentException("out must not be null");
        }
        if (pool == null) {
            throw new IllegalArgumentException("pool must not be null");
        }
        out.clear();
        return decodeRecords(payload, length, out, pool);
    }

    private static int decodeRecords(
            byte[] payload, int length, List<TradeHistoryRecord> out,
            TradeHistoryRecordPool pool) {
        if (payload == null || length < HEADER_LENGTH || length > payload.length) {
            throw new IllegalArgumentException(
                    "trade history batch too short: " + (payload == null ? 0 : length));
        }
        int p = 0;
        int magic = BigEndianBytes.getInt(payload, p);
        p += Integer.BYTES;
        short version = BigEndianBytes.getShort(payload, p);
        p += Short.BYTES;
        if (magic != MAGIC) {
            throw new IllegalArgumentException(
                    "invalid trade history batch magic: 0x" + Integer.toHexString(magic));
        }
        if (version != VERSION) {
            throw new IllegalArgumentException(
                    "unsupported trade history batch version: " + version);
        }
        int slot = BigEndianBytes.getInt(payload, p);
        p += Integer.BYTES;
        if (slot < 0) {
            throw new IllegalArgumentException("invalid trade history batch slot: " + slot);
        }
        int count = BigEndianBytes.getInt(payload, p);
        p += Integer.BYTES;
        if (count < 1 || count > MAX_RECORDS
                || (long) count * RECORD_LENGTH != length - p) {
            throw new IllegalArgumentException(
                    "invalid trade history batch record count: " + count);
        }
        for (int i = 0; i < count; i++) {
            long tradeId = BigEndianBytes.getLong(payload, p);
            p += Long.BYTES;
            int symbolId = BigEndianBytes.getInt(payload, p);
            p += Integer.BYTES;
            long price = BigEndianBytes.getLong(payload, p);
            p += Long.BYTES;
            long quantity = BigEndianBytes.getLong(payload, p);
            p += Long.BYTES;
            long amount = BigEndianBytes.getLong(payload, p);
            p += Long.BYTES;
            long takerOrderId = BigEndianBytes.getLong(payload, p);
            p += Long.BYTES;
            long makerOrderId = BigEndianBytes.getLong(payload, p);
            p += Long.BYTES;
            byte takerSide = payload[p++];
            long executedAtMicros = BigEndianBytes.getLong(payload, p);
            p += Long.BYTES;
            TradeHistoryRecord record = pool == null
                    ? new TradeHistoryRecord() : pool.acquire();
            record.set(
                    tradeId, symbolId, price, quantity, amount,
                    takerOrderId, makerOrderId, takerSide, executedAtMicros);
            out.add(record);
        }
        if (p != length) {
            throw new IllegalArgumentException(
                    "trade history batch has trailing bytes: " + (length - p));
        }
        return slot;
    }

    /** 是否为成交历史批次信封；仅检查固定魔数。 */
    public static boolean isBatch(byte[] payload) {
        return payload != null
                && payload.length >= Integer.BYTES
                && ((payload[0] & 0xFF) << 24
                        | (payload[1] & 0xFF) << 16
                        | (payload[2] & 0xFF) << 8
                        | (payload[3] & 0xFF)) == MAGIC;
    }
}
