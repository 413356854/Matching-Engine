package com.exchange.common.rpc;

import java.util.ArrayList;
import java.util.List;

/**
 * Order Slot 分 lane 入口队列的批次信封。
 *
 * <p>WAL Order consumer 把提交/newOrder、提交/cancelOrder、冻结回执按目标 Order Slot 和
 * 执行分支分别聚合：newOrder 进入 insert 队列，cancelOrder 与 freezeAck 进入 update 队列。
 * 每个批次只携带一个分支的列表，最多 {@value #MAX_RECORDS} 条。序列号按**批次记录**分配：
 * 整个批次只有一个 {@code sequence}（该批次在所属 Order Slot WAL 中的批次序列号），记录
 * 列表内不再逐条带序列号。同一 Slot 的 insert/update 批次共享同一批次序列号空间，取号、
 * 写 Ring（WAL 文件）和下发队列按同一个批次顺序执行。</p>
 *
 * <pre>
 * batch := magic:int("OSBT") | version:short(3) | slot:int | lane:byte
 *          | sequence:long | recordCount:int
 *          | recordCount × (payloadLength:int | payload)
 *
 * lane  := 1 (INSERT: newOrder) | 2 (UPDATE: freezeAck / cancelOrder)
 * </pre>
 *
 * <p>版本 3 取消了逐条记录序列号（记录头只保留 payloadLength），并增加批次级
 * {@code sequence}；旧版本 2 的 {@code {slot,lane,recordCount,record×(...sequence...)}}
 * 格式不兼容并被拒绝，避免两种信封在同一队列上混用。</p>
 */
public final class OrderSlotBatchCodec {

    /** "OSBT"：Order Slot Batch Transport。 */
    public static final int MAGIC = 0x4F534254;
    /** 当前分 lane 单列表、批次序列号信封版本。 */
    public static final short VERSION = 3;
    /** 固定头长度：magic | version | slot | lane | sequence | recordCount。 */
    public static final int HEADER_LENGTH = 4 + 2 + 4 + 1 + 8 + 4;
    /** 批次内单条记录头长度：payloadLength（不再逐条存序列号）。 */
    public static final int RECORD_HEADER_LENGTH = Integer.BYTES;
    /** 单个 insert/update 批次的最大记录数。 */
    public static final int MAX_RECORDS = BatchLimits.BATCH_MAX_RECORDS;

    /** 单个 Order Slot 的执行分支。 */
    public enum Lane {
        INSERT((byte) 1),
        UPDATE((byte) 2);

        private final byte code;

        Lane(byte code) {
            this.code = code;
        }

        public byte code() {
            return code;
        }

        static Lane fromCode(byte code) {
            return switch (code) {
                case 1 -> INSERT;
                case 2 -> UPDATE;
                default -> throw new IllegalArgumentException(
                        "invalid order slot batch lane: " + code);
            };
        }
    }

    /** 原始业务消息记录（只有 payload，批次序列号在 {@link Batch#sequence()} 上）。 */
    public record Record(byte[] payload) {
        public Record {
            if (payload == null) {
                throw new IllegalArgumentException("payload must not be null");
            }
        }
    }

    /**
     * 批次信封一次性解码出的入口消息对象集合（保留批次顺序与批次序列号；update lane 用
     * {@code sequence} + {@code recordCount} 产出 settle 批次记录回补水位）。每条 payload
     * 直接在批次字节切片上解码为 {@link OrderIngressCodec.Message}，不产生逐条 payload
     * {@code byte[]} 拷贝与流对象。
     */
    public record DecodedBatch(
            int slot,
            Lane lane,
            long sequence,
            List<OrderIngressCodec.Message> messages) {
        public DecodedBatch {
            if (slot < 0) {
                throw new IllegalArgumentException("slot must be >= 0");
            }
            if (lane == null) {
                throw new IllegalArgumentException("lane must not be null");
            }
            if (sequence < 0L) {
                throw new IllegalArgumentException("sequence must be >= 0: " + sequence);
            }
            if (messages == null) {
                throw new IllegalArgumentException("messages must not be null");
            }
            messages = List.copyOf(messages);
            if (messages.isEmpty()) {
                throw new IllegalArgumentException("order slot batch must not be empty");
            }
            if (messages.size() > MAX_RECORDS) {
                throw new IllegalArgumentException(
                        "order slot batch exceeds " + MAX_RECORDS + ": " + messages.size());
            }
        }

        public int recordCount() {
            return messages.size();
        }
    }

    /** 发往一个 Order Slot 的 insert 或 update 队列的单列表批次。 */
    public record Batch(int slot, Lane lane, long sequence, List<Record> records) {
        public Batch {
            if (slot < 0) {
                throw new IllegalArgumentException("slot must be >= 0: " + slot);
            }
            if (lane == null) {
                throw new IllegalArgumentException("lane must not be null");
            }
            if (sequence < 0L) {
                throw new IllegalArgumentException("sequence must be >= 0: " + sequence);
            }
            if (records == null) {
                throw new IllegalArgumentException("records must not be null");
            }
            records = List.copyOf(records);
            if (records.isEmpty()) {
                throw new IllegalArgumentException("order slot batch must not be empty");
            }
            if (records.size() > MAX_RECORDS) {
                throw new IllegalArgumentException(
                        "order slot batch exceeds " + MAX_RECORDS + ": " + records.size());
            }
        }

        public int recordCount() {
            return records.size();
        }
    }

    private OrderSlotBatchCodec() {
    }

    public static byte[] encode(Batch batch) {
        if (batch == null) {
            throw new IllegalArgumentException("batch must not be null");
        }
        long encodedBytes = HEADER_LENGTH + encodedRecordsLength(batch.records());
        if (encodedBytes > Integer.MAX_VALUE) {
            throw new IllegalArgumentException("order slot batch too large: " + encodedBytes);
        }
        byte[] bytes = new byte[(int) encodedBytes];
        int p = writeHeader(bytes, batch.slot(), batch.lane(), batch.sequence(),
                batch.records().size());
        for (Record record : batch.records()) {
            byte[] payload = record.payload();
            BigEndianBytes.putInt(bytes, p, payload.length);
            p += RECORD_HEADER_LENGTH;
            System.arraycopy(payload, 0, bytes, p, payload.length);
            p += payload.length;
        }
        return bytes;
    }

    private static int writeHeader(
            byte[] target, int slot, Lane lane, long sequence, int count) {
        int p = 0;
        BigEndianBytes.putInt(target, p, MAGIC);
        p += Integer.BYTES;
        BigEndianBytes.putShort(target, p, VERSION);
        p += Short.BYTES;
        BigEndianBytes.putInt(target, p, slot);
        p += Integer.BYTES;
        target[p++] = lane.code();
        BigEndianBytes.putLong(target, p, sequence);
        p += Long.BYTES;
        BigEndianBytes.putInt(target, p, count);
        return p + Integer.BYTES;
    }

    public static byte[] encode(
            int slot, Lane lane, long sequence, List<Record> records) {
        return encode(new Batch(slot, lane, sequence, records));
    }

    public static Batch decode(byte[] batch) {
        if (batch == null || batch.length < HEADER_LENGTH) {
            throw new IllegalArgumentException(
                    "order slot batch too short: " + (batch == null ? 0 : batch.length));
        }
        int p = 0;
        int magic = BigEndianBytes.getInt(batch, p);
        p += Integer.BYTES;
        short version = BigEndianBytes.getShort(batch, p);
        p += Short.BYTES;
        if (magic != MAGIC) {
            throw new IllegalArgumentException(
                    "invalid order slot batch magic: 0x" + Integer.toHexString(magic));
        }
        if (version != VERSION) {
            throw new IllegalArgumentException(
                    "unsupported order slot batch version: " + version);
        }
        int slot = BigEndianBytes.getInt(batch, p);
        p += Integer.BYTES;
        Lane lane = Lane.fromCode(batch[p++]);
        long sequence = BigEndianBytes.getLong(batch, p);
        p += Long.BYTES;
        int count = BigEndianBytes.getInt(batch, p);
        p += Integer.BYTES;
        if (count < 1 || count > MAX_RECORDS
                || count > (batch.length - p) / RECORD_HEADER_LENGTH) {
            throw new IllegalArgumentException(
                    "invalid order slot batch record count: " + count);
        }
        List<Record> records = new ArrayList<>(count);
        for (int i = 0; i < count; i++) {
            if (batch.length - p < RECORD_HEADER_LENGTH) {
                throw new IllegalArgumentException("order slot batch record header truncated");
            }
            int length = BigEndianBytes.getInt(batch, p);
            p += RECORD_HEADER_LENGTH;
            if (length < 0 || length > batch.length - p) {
                throw new IllegalArgumentException(
                        "invalid order slot batch payload length: " + length);
            }
            byte[] payload = new byte[length];
            System.arraycopy(batch, p, payload, 0, length);
            p += length;
            records.add(new Record(payload));
        }
        if (p != batch.length) {
            throw new IllegalArgumentException(
                    "order slot batch has trailing bytes: " + (batch.length - p));
        }
        return new Batch(slot, lane, sequence, records);
    }

    /**
     * 与 {@link #decode(byte[])} 使用同一批次线格式，但一次性把每条 payload 切片直接解码为
     * {@link OrderIngressCodec.Message}（NEW_ORDER/CANCEL/FREEZE_ACK），不再向调用方返回逐条
     * payload {@code byte[]}，调用方无需再逐条调用 {@link OrderIngressCodec#decode(byte[])}。
     * 任一记录格式非法会使整个批次解码失败。
     */
    public static DecodedBatch decodeMessages(byte[] batch) {
        return decodeMessagesRange(batch, 0, batch == null ? 0 : batch.length, true);
    }

    /**
     * Order Slot 入站热路径：从复用的入站缓冲切片 {@code batch[offset, offset + length)} 解码，
     * 并跳过 Order 侧不读取的 {@code clientOrderId} 字符串解码（
     * {@code OrderRequest.clientOrderId()} 固定为 ""，见
     * {@link OrderIngressCodec#decodeForOrderSlot(byte[], int, int)}）。
     * 信封线格式、字段校验与 {@link #decodeMessages(byte[])} 一致（含截断/尾随字节检查）。
     */
    public static DecodedBatch decodeMessagesForSlot(byte[] batch, int offset, int length) {
        return decodeMessagesRange(batch, offset, length, false);
    }

    private static DecodedBatch decodeMessagesRange(
            byte[] batch, int offset, int length, boolean decodeClientOrderId) {
        if (batch == null || length < HEADER_LENGTH
                || offset < 0 || offset > batch.length - length) {
            throw new IllegalArgumentException(
                    "order slot batch too short: " + (batch == null ? 0 : length));
        }
        int end = offset + length;
        int magic = readInt(batch, offset);
        short version = readShort(batch, offset + 4);
        if (magic != MAGIC) {
            throw new IllegalArgumentException(
                    "invalid order slot batch magic: 0x" + Integer.toHexString(magic));
        }
        if (version != VERSION) {
            throw new IllegalArgumentException(
                    "unsupported order slot batch version: " + version);
        }
        int slot = readInt(batch, offset + 6);
        Lane lane = Lane.fromCode(batch[offset + 10]);
        long sequence = readLong(batch, offset + 11);
        int count = readInt(batch, offset + 19);
        if (count < 1 || count > MAX_RECORDS) {
            throw new IllegalArgumentException(
                    "invalid order slot batch record count: " + count);
        }
        int pos = offset + HEADER_LENGTH;
        List<OrderIngressCodec.Message> messages = new ArrayList<>(count);
        for (int i = 0; i < count; i++) {
            if (end - pos < RECORD_HEADER_LENGTH) {
                throw new IllegalArgumentException(
                        "order slot batch record header truncated");
            }
            int recordLength = readInt(batch, pos);
            pos += RECORD_HEADER_LENGTH;
            if (recordLength < 0 || recordLength > end - pos) {
                throw new IllegalArgumentException(
                        "invalid order slot batch payload length: " + recordLength);
            }
            messages.add(decodeClientOrderId
                    ? OrderIngressCodec.decode(batch, pos, recordLength)
                    : OrderIngressCodec.decodeForOrderSlot(batch, pos, recordLength));
            pos += recordLength;
        }
        if (pos != end) {
            throw new IllegalArgumentException(
                    "order slot batch has trailing bytes: " + (end - pos));
        }
        return new DecodedBatch(slot, lane, sequence, messages);
    }

    /**
     * 直接按 payload 列表编码单列表批次（WAL 投送热路径）：批次只带一个 {@code sequence}，
     * 与 {@link #encode(int, Lane, long, List)} 生成的字节完全一致，但不会构造 {@link Record}
     * 列表、{@code Batch} record 及其 {@code List.copyOf} 拷贝。
     *
     * <p>校验与 {@code encode(int, Lane, long, List<Record>)} 等价：slot >= 0、lane 非空、
     * payloads 非空且 1..{@value #MAX_RECORDS} 条、每条 payload 非空、sequence >= 0、
     * 编码后字节数不超过 int 上限。</p>
     */
    public static byte[] encodePayloads(
            int slot, Lane lane, long sequence, List<byte[]> payloads) {
        int length = encodedPayloadsLength(slot, lane, sequence, payloads);
        byte[] bytes = new byte[length];
        writePayloads(bytes, length, slot, lane, sequence, payloads);
        return bytes;
    }

    /** 编码所需精确字节数（含头与各记录长度前缀），供复用缓冲按需扩容。 */
    public static int encodedPayloadsLength(
            int slot, Lane lane, long sequence, List<byte[]> payloads) {
        if (slot < 0) {
            throw new IllegalArgumentException("slot must be >= 0: " + slot);
        }
        if (lane == null) {
            throw new IllegalArgumentException("lane must not be null");
        }
        if (sequence < 0L) {
            throw new IllegalArgumentException("sequence must be >= 0: " + sequence);
        }
        if (payloads == null) {
            throw new IllegalArgumentException("payloads must not be null");
        }
        int count = payloads.size();
        if (count < 1 || count > MAX_RECORDS) {
            throw new IllegalArgumentException(
                    "invalid order slot batch record count: " + count);
        }
        long encodedBytes = HEADER_LENGTH;
        for (int i = 0; i < count; i++) {
            byte[] payload = payloads.get(i);
            if (payload == null) {
                throw new IllegalArgumentException("payload must not be null");
            }
            encodedBytes += RECORD_HEADER_LENGTH + payload.length;
        }
        if (encodedBytes > Integer.MAX_VALUE) {
            throw new IllegalArgumentException("order slot batch too large: " + encodedBytes);
        }
        return (int) encodedBytes;
    }

    /** 把单列表批次编码进调用方复用缓冲，返回写入长度（不分配信封数组）。 */
    public static int encodePayloadsInto(
            int slot, Lane lane, long sequence, List<byte[]> payloads, byte[] target) {
        int length = encodedPayloadsLength(slot, lane, sequence, payloads);
        if (target == null || target.length < length) {
            throw new IllegalArgumentException(
                    "order slot batch encode target too small: required=" + length
                            + (target == null ? "" : ", capacity=" + target.length));
        }
        writePayloads(target, length, slot, lane, sequence, payloads);
        return length;
    }

    private static void writePayloads(
            byte[] target, int length, int slot, Lane lane, long sequence,
            List<byte[]> payloads) {
        int count = payloads.size();
        int p = writeHeader(target, slot, lane, sequence, count);
        for (int i = 0; i < count; i++) {
            byte[] payload = payloads.get(i);
            BigEndianBytes.putInt(target, p, payload.length);
            p += RECORD_HEADER_LENGTH;
            System.arraycopy(payload, 0, target, p, payload.length);
            p += payload.length;
        }
    }

    /** 是否为当前版本的 Order Slot 批次信封；仅检查固定魔数。 */
    public static boolean isBatch(byte[] payload) {
        return payload != null
                && payload.length >= Integer.BYTES
                && ((payload[0] & 0xFF) << 24
                        | (payload[1] & 0xFF) << 16
                        | (payload[2] & 0xFF) << 8
                        | (payload[3] & 0xFF)) == MAGIC;
    }

    private static long encodedRecordsLength(List<Record> records) {
        long bytes = 0L;
        for (Record record : records) {
            if (record == null) {
                throw new IllegalArgumentException("record must not be null");
            }
            bytes += RECORD_HEADER_LENGTH + record.payload().length;
        }
        return bytes;
    }

    private static short readShort(byte[] bytes, int offset) {
        return (short) (((bytes[offset] & 0xFF) << 8) | (bytes[offset + 1] & 0xFF));
    }

    private static int readInt(byte[] bytes, int offset) {
        return ((bytes[offset] & 0xFF) << 24)
                | ((bytes[offset + 1] & 0xFF) << 16)
                | ((bytes[offset + 2] & 0xFF) << 8)
                | (bytes[offset + 3] & 0xFF);
    }

    private static long readLong(byte[] bytes, int offset) {
        return ((long) (bytes[offset] & 0xFF) << 56)
                | ((long) (bytes[offset + 1] & 0xFF) << 48)
                | ((long) (bytes[offset + 2] & 0xFF) << 40)
                | ((long) (bytes[offset + 3] & 0xFF) << 32)
                | ((long) (bytes[offset + 4] & 0xFF) << 24)
                | ((long) (bytes[offset + 5] & 0xFF) << 16)
                | ((long) (bytes[offset + 6] & 0xFF) << 8)
                | (bytes[offset + 7] & 0xFF);
    }

}
