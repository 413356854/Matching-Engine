package com.exchange.common.rpc;

import com.exchange.common.history.FundsFlowRecord;
import com.exchange.common.history.FundsFlowRecordPool;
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
    /** 单帧最大信封字节数（{@code HEADER_LENGTH + MAX_RECORDS × RECORD_LENGTH} = 69,014）。 */
    public static final int MAX_ENVELOPE_LENGTH =
            HEADER_LENGTH + MAX_RECORDS * RECORD_LENGTH;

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
        int count = validateRecords(slot, records, 0, records == null ? 0 : records.size());
        long encodedBytes = HEADER_LENGTH + (long) RECORD_LENGTH * count;
        if (encodedBytes > Integer.MAX_VALUE) {
            throw new IllegalArgumentException("funds flow batch too large: " + encodedBytes);
        }
        byte[] bytes = new byte[(int) encodedBytes];
        writeBatch(bytes, slot, records, 0, count);
        return bytes;
    }

    /**
     * 把整批记录编码进调用方提供的复用缓冲，返回写入长度；不分配 {@code byte[]}/{@code Batch}/
     * {@code List.copyOf}，供 per-slot 复用编码缓冲直写 Aeron 使用。
     */
    public static int encodeInto(int slot, List<FundsFlowRecord> records, byte[] target) {
        return encodeInto(slot, records, 0, records == null ? 0 : records.size(), target);
    }

    /** 同 {@link #encodeInto(int, List, byte[])}，只编码 {@code records[from, to)} 子区间，避免 subList 分配。 */
    public static int encodeInto(
            int slot, List<FundsFlowRecord> records, int from, int to, byte[] target) {
        int count = validateRecords(slot, records, from, to);
        int length = HEADER_LENGTH + RECORD_LENGTH * count;
        if (target == null || target.length < length) {
            throw new IllegalArgumentException(
                    "funds flow encode target too small: required=" + length
                            + (target == null ? "" : ", capacity=" + target.length));
        }
        writeBatch(target, slot, records, from, count);
        return length;
    }

    private static int validateRecords(int slot, List<FundsFlowRecord> records, int from, int to) {
        if (slot < 0) {
            throw new IllegalArgumentException("slot must be >= 0");
        }
        if (records == null) {
            throw new IllegalArgumentException("records must not be null");
        }
        if (from < 0 || to > records.size() || from > to) {
            throw new IllegalArgumentException(
                    "invalid funds flow batch range: from=" + from + ", to=" + to
                            + ", records=" + records.size());
        }
        int count = to - from;
        if (count < 1) {
            throw new IllegalArgumentException("funds flow batch must not be empty");
        }
        if (count > MAX_RECORDS) {
            throw new IllegalArgumentException(
                    "funds flow batch exceeds " + MAX_RECORDS + ": " + count);
        }
        return count;
    }

    private static void writeBatch(
            byte[] target, int slot, List<FundsFlowRecord> records, int from, int count) {
        int p = 0;
        BigEndianBytes.putInt(target, p, MAGIC);
        p += Integer.BYTES;
        BigEndianBytes.putShort(target, p, VERSION);
        p += Short.BYTES;
        BigEndianBytes.putInt(target, p, slot);
        p += Integer.BYTES;
        BigEndianBytes.putInt(target, p, count);
        p += Integer.BYTES;
        for (int i = from; i < from + count; i++) {
            FundsFlowRecord record = records.get(i);
            if (record == null) {
                throw new IllegalArgumentException("funds flow record must not be null");
            }
            BigEndianBytes.putLong(target, p, record.eventId());
            p += Long.BYTES;
            BigEndianBytes.putLong(target, p, record.userId());
            p += Long.BYTES;
            BigEndianBytes.putInt(target, p, record.accountId());
            p += Integer.BYTES;
            target[p++] = record.op();
            BigEndianBytes.putLong(target, p, record.orderId());
            p += Long.BYTES;
            BigEndianBytes.putLong(target, p, record.tradeId());
            p += Long.BYTES;
            BigEndianBytes.putLong(target, p, record.amount());
            p += Long.BYTES;
            BigEndianBytes.putLong(target, p, record.availableAfter());
            p += Long.BYTES;
            BigEndianBytes.putLong(target, p, record.frozenAfter());
            p += Long.BYTES;
            BigEndianBytes.putLong(target, p, record.occurredAtMicros());
            p += Long.BYTES;
        }
    }

    public static Batch decode(byte[] payload) {
        List<FundsFlowRecord> records = new ArrayList<>();
        int slot = decodeRecords(payload, payload == null ? 0 : payload.length, records, null);
        return new Batch(slot, records);
    }

    /**
     * 池化解码：解码批次到调用方提供的可变列表，记录实例从 {@code pool} 复用，避免逐条分配
     * （供 history 消费端/归档回放的单线程消费循环使用）。
     *
     * <p>本方法会先清空 {@code out}；返回批次 slot。调用方在消费完 {@code out} 后必须调用
     * {@link FundsFlowRecordPool#reset()} 归还本批记录（即使解码抛异常也应 reset，out 已清空）。</p>
     */
    public static int decodeInto(byte[] payload, List<FundsFlowRecord> out, FundsFlowRecordPool pool) {
        return decodeInto(payload, payload == null ? 0 : payload.length, out, pool);
    }

    /**
     * 同 {@link #decodeInto(byte[], List, FundsFlowRecordPool)}，但只解码 {@code payload[0, length)}：
     * 供消费端把 payload 拷入长度固定的复用缓冲后按实际长度解码（缓冲尾部残留内容被忽略）。
     */
    public static int decodeInto(
            byte[] payload, int length, List<FundsFlowRecord> out, FundsFlowRecordPool pool) {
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
            byte[] payload, int length, List<FundsFlowRecord> out, FundsFlowRecordPool pool) {
        if (payload == null || length < HEADER_LENGTH || length > payload.length) {
            throw new IllegalArgumentException(
                    "funds flow batch too short: " + (payload == null ? 0 : length));
        }
        int p = 0;
        int magic = BigEndianBytes.getInt(payload, p);
        p += Integer.BYTES;
        short version = BigEndianBytes.getShort(payload, p);
        p += Short.BYTES;
        if (magic != MAGIC) {
            throw new IllegalArgumentException(
                    "invalid funds flow batch magic: 0x" + Integer.toHexString(magic));
        }
        if (version != VERSION) {
            throw new IllegalArgumentException(
                    "unsupported funds flow batch version: " + version);
        }
        int slot = BigEndianBytes.getInt(payload, p);
        p += Integer.BYTES;
        if (slot < 0) {
            throw new IllegalArgumentException("invalid funds flow batch slot: " + slot);
        }
        int count = BigEndianBytes.getInt(payload, p);
        p += Integer.BYTES;
        if (count < 1 || count > MAX_RECORDS
                || (long) count * RECORD_LENGTH != length - p) {
            throw new IllegalArgumentException(
                    "invalid funds flow batch record count: " + count);
        }
        for (int i = 0; i < count; i++) {
            long eventId = BigEndianBytes.getLong(payload, p);
            p += Long.BYTES;
            long userId = BigEndianBytes.getLong(payload, p);
            p += Long.BYTES;
            int accountId = BigEndianBytes.getInt(payload, p);
            p += Integer.BYTES;
            byte op = payload[p++];
            long orderId = BigEndianBytes.getLong(payload, p);
            p += Long.BYTES;
            long tradeId = BigEndianBytes.getLong(payload, p);
            p += Long.BYTES;
            long amount = BigEndianBytes.getLong(payload, p);
            p += Long.BYTES;
            long availableAfter = BigEndianBytes.getLong(payload, p);
            p += Long.BYTES;
            long frozenAfter = BigEndianBytes.getLong(payload, p);
            p += Long.BYTES;
            long occurredAtMicros = BigEndianBytes.getLong(payload, p);
            p += Long.BYTES;
            FundsFlowRecord record = pool == null ? new FundsFlowRecord() : pool.acquire();
            record.set(
                    eventId, userId, accountId, op, orderId, tradeId,
                    amount, availableAfter, frozenAfter, occurredAtMicros);
            out.add(record);
        }
        if (p != length) {
            throw new IllegalArgumentException(
                    "funds flow batch has trailing bytes: " + (length - p));
        }
        return slot;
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
