package com.exchange.common.rpc;

import com.exchange.common.history.FundsFlowRecord;
import java.nio.BufferUnderflowException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.ArrayList;
import java.util.List;

/**
 * Account 资金流水流的批量信封（{@code account-funds-flow-aeron}）。
 *
 * <pre>
 * batch := magic:int("FFBT") | version:short(1) | slot:int | count:int
 *          | count × record
 * record := eventId:long | userId:long | accountId:int | op:byte
 *           | orderId:long | tradeId:long | amount:long
 *           | availableAfter:long | frozenAfter:long | occurredAtMicros:long
 * </pre>
 *
 * <p>每条记录对应一次账户余额变动（存入/冻结/释放/结算腿），按 Account Slot 的入站命令批次
 * 边界整批发送，单批最多 {@value #MAX_RECORDS} 条。</p>
 */
public final class FundsFlowBatchCodec {

    /** "FFBT"：Funds Flow Batch Transport。 */
    public static final int MAGIC = 0x46464254;
    public static final short VERSION = 1;
    public static final int HEADER_LENGTH = Integer.BYTES + Short.BYTES + Integer.BYTES + Integer.BYTES;
    /** 8 × long + int + byte = 69 字节。 */
    public static final int RECORD_LENGTH = 8 * Long.BYTES + Integer.BYTES + 1;
    public static final int MAX_RECORDS = BatchLimits.BATCH_MAX_RECORDS;

    private FundsFlowBatchCodec() {
    }

    public record Batch(int slot, List<FundsFlowRecord> records) {
        public Batch {
            if (slot < 0) {
                throw new IllegalArgumentException("slot must be >= 0");
            }
            if (records == null) {
                throw new IllegalArgumentException("records must not be null");
            }
            records = List.copyOf(records);
            if (records.isEmpty()) {
                throw new IllegalArgumentException("funds flow batch must not be empty");
            }
            if (records.size() > MAX_RECORDS) {
                throw new IllegalArgumentException(
                        "funds flow batch exceeds " + MAX_RECORDS + ": " + records.size());
            }
        }
    }

    public static byte[] encode(int slot, List<FundsFlowRecord> records) {
        Batch batch = new Batch(slot, records);
        long encodedBytes = HEADER_LENGTH + (long) RECORD_LENGTH * batch.records().size();
        if (encodedBytes > Integer.MAX_VALUE) {
            throw new IllegalArgumentException("funds flow batch too large: " + encodedBytes);
        }
        byte[] bytes = new byte[(int) encodedBytes];
        ByteBuffer out = ByteBuffer.wrap(bytes).order(ByteOrder.BIG_ENDIAN);
        out.putInt(MAGIC);
        out.putShort(VERSION);
        out.putInt(batch.slot());
        out.putInt(batch.records().size());
        for (FundsFlowRecord record : batch.records()) {
            if (record == null) {
                throw new IllegalArgumentException("funds flow record must not be null");
            }
            out.putLong(record.eventId());
            out.putLong(record.userId());
            out.putInt(record.accountId());
            out.put(record.op());
            out.putLong(record.orderId());
            out.putLong(record.tradeId());
            out.putLong(record.amount());
            out.putLong(record.availableAfter());
            out.putLong(record.frozenAfter());
            out.putLong(record.occurredAtMicros());
        }
        return bytes;
    }

    public static Batch decode(byte[] payload) {
        if (payload == null || payload.length < HEADER_LENGTH) {
            throw new IllegalArgumentException(
                    "funds flow batch too short: " + (payload == null ? 0 : payload.length));
        }
        try {
            ByteBuffer in = ByteBuffer.wrap(payload).order(ByteOrder.BIG_ENDIAN);
            int magic = in.getInt();
            short version = in.getShort();
            if (magic != MAGIC) {
                throw new IllegalArgumentException(
                        "invalid funds flow batch magic: 0x" + Integer.toHexString(magic));
            }
            if (version != VERSION) {
                throw new IllegalArgumentException(
                        "unsupported funds flow batch version: " + version);
            }
            int slot = in.getInt();
            if (slot < 0) {
                throw new IllegalArgumentException("invalid funds flow batch slot: " + slot);
            }
            int count = in.getInt();
            if (count < 1 || count > MAX_RECORDS
                    || (long) count * RECORD_LENGTH != in.remaining()) {
                throw new IllegalArgumentException(
                        "invalid funds flow batch record count: " + count);
            }
            List<FundsFlowRecord> records = new ArrayList<>(count);
            for (int i = 0; i < count; i++) {
                records.add(new FundsFlowRecord(
                        in.getLong(),
                        in.getLong(),
                        in.getInt(),
                        in.get(),
                        in.getLong(),
                        in.getLong(),
                        in.getLong(),
                        in.getLong(),
                        in.getLong(),
                        in.getLong()));
            }
            if (in.hasRemaining()) {
                throw new IllegalArgumentException(
                        "funds flow batch has trailing bytes: " + in.remaining());
            }
            return new Batch(slot, records);
        } catch (BufferUnderflowException e) {
            throw new IllegalArgumentException("funds flow batch truncated", e);
        }
    }

    /** 是否为资金流水批次信封；仅检查固定魔数。 */
    public static boolean isBatch(byte[] payload) {
        return payload != null
                && payload.length >= Integer.BYTES
                && ((payload[0] & 0xFF) << 24
                        | (payload[1] & 0xFF) << 16
                        | (payload[2] & 0xFF) << 8
                        | (payload[3] & 0xFF)) == MAGIC;
    }
}
