package com.exchange.common.rpc;

import com.exchange.common.history.TradeHistoryRecord;
import java.nio.BufferUnderflowException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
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

    public static byte[] encode(int slot, List<TradeHistoryRecord> records) {
        Batch batch = new Batch(slot, records);
        long encodedBytes = HEADER_LENGTH + (long) RECORD_LENGTH * batch.records().size();
        if (encodedBytes > Integer.MAX_VALUE) {
            throw new IllegalArgumentException("trade history batch too large: " + encodedBytes);
        }
        byte[] bytes = new byte[(int) encodedBytes];
        ByteBuffer out = ByteBuffer.wrap(bytes).order(ByteOrder.BIG_ENDIAN);
        out.putInt(MAGIC);
        out.putShort(VERSION);
        out.putInt(batch.slot());
        out.putInt(batch.records().size());
        for (TradeHistoryRecord record : batch.records()) {
            if (record == null) {
                throw new IllegalArgumentException("trade history record must not be null");
            }
            out.putLong(record.tradeId());
            out.putInt(record.symbolId());
            out.putLong(record.price());
            out.putLong(record.quantity());
            out.putLong(record.amount());
            out.putLong(record.takerOrderId());
            out.putLong(record.makerOrderId());
            out.put(record.takerSide());
            out.putLong(record.executedAtMicros());
        }
        return bytes;
    }

    public static Batch decode(byte[] payload) {
        if (payload == null || payload.length < HEADER_LENGTH) {
            throw new IllegalArgumentException(
                    "trade history batch too short: " + (payload == null ? 0 : payload.length));
        }
        try {
            ByteBuffer in = ByteBuffer.wrap(payload).order(ByteOrder.BIG_ENDIAN);
            int magic = in.getInt();
            short version = in.getShort();
            if (magic != MAGIC) {
                throw new IllegalArgumentException(
                        "invalid trade history batch magic: 0x" + Integer.toHexString(magic));
            }
            if (version != VERSION) {
                throw new IllegalArgumentException(
                        "unsupported trade history batch version: " + version);
            }
            int slot = in.getInt();
            if (slot < 0) {
                throw new IllegalArgumentException("invalid trade history batch slot: " + slot);
            }
            int count = in.getInt();
            if (count < 1 || count > MAX_RECORDS
                    || (long) count * RECORD_LENGTH != in.remaining()) {
                throw new IllegalArgumentException(
                        "invalid trade history batch record count: " + count);
            }
            List<TradeHistoryRecord> records = new ArrayList<>(count);
            for (int i = 0; i < count; i++) {
                records.add(new TradeHistoryRecord(
                        in.getLong(),
                        in.getInt(),
                        in.getLong(),
                        in.getLong(),
                        in.getLong(),
                        in.getLong(),
                        in.getLong(),
                        in.get(),
                        in.getLong()));
            }
            if (in.hasRemaining()) {
                throw new IllegalArgumentException(
                        "trade history batch has trailing bytes: " + in.remaining());
            }
            return new Batch(slot, records);
        } catch (BufferUnderflowException e) {
            throw new IllegalArgumentException("trade history batch truncated", e);
        }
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
