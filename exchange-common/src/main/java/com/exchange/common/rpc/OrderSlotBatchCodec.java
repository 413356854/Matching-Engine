package com.exchange.common.rpc;

import java.nio.BufferUnderflowException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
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
        ByteBuffer out = ByteBuffer.wrap(bytes).order(ByteOrder.BIG_ENDIAN);
        out.putInt(MAGIC);
        out.putShort(VERSION);
        out.putInt(batch.slot());
        out.put(batch.lane().code());
        out.putLong(batch.sequence());
        out.putInt(batch.records().size());
        for (Record record : batch.records()) {
            out.putInt(record.payload().length);
            out.put(record.payload());
        }
        return bytes;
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
        try {
            ByteBuffer in = ByteBuffer.wrap(batch).order(ByteOrder.BIG_ENDIAN);
            int magic = in.getInt();
            short version = in.getShort();
            if (magic != MAGIC) {
                throw new IllegalArgumentException(
                        "invalid order slot batch magic: 0x" + Integer.toHexString(magic));
            }
            if (version != VERSION) {
                throw new IllegalArgumentException(
                        "unsupported order slot batch version: " + version);
            }
            int slot = in.getInt();
            Lane lane = Lane.fromCode(in.get());
            long sequence = in.getLong();
            List<Record> records = readRecords(in);
            if (in.hasRemaining()) {
                throw new IllegalArgumentException(
                        "order slot batch has trailing bytes: " + in.remaining());
            }
            return new Batch(slot, lane, sequence, records);
        } catch (BufferUnderflowException e) {
            throw new IllegalArgumentException("order slot batch truncated", e);
        }
    }

    /**
     * 与 {@link #decode(byte[])} 使用同一批次线格式，但一次性把每条 payload 切片直接解码为
     * {@link OrderIngressCodec.Message}（NEW_ORDER/CANCEL/FREEZE_ACK），不再向调用方返回逐条
     * payload {@code byte[]}，调用方无需再逐条调用 {@link OrderIngressCodec#decode(byte[])}。
     * 任一记录格式非法会使整个批次解码失败。
     */
    public static DecodedBatch decodeMessages(byte[] batch) {
        if (batch == null || batch.length < HEADER_LENGTH) {
            throw new IllegalArgumentException(
                    "order slot batch too short: " + (batch == null ? 0 : batch.length));
        }
        int magic = readInt(batch, 0);
        short version = readShort(batch, 4);
        if (magic != MAGIC) {
            throw new IllegalArgumentException(
                    "invalid order slot batch magic: 0x" + Integer.toHexString(magic));
        }
        if (version != VERSION) {
            throw new IllegalArgumentException(
                    "unsupported order slot batch version: " + version);
        }
        int slot = readInt(batch, 6);
        Lane lane = Lane.fromCode(batch[10]);
        long sequence = readLong(batch, 11);
        int count = readInt(batch, 19);
        if (count < 1 || count > MAX_RECORDS) {
            throw new IllegalArgumentException(
                    "invalid order slot batch record count: " + count);
        }
        int pos = HEADER_LENGTH;
        List<OrderIngressCodec.Message> messages = new ArrayList<>(count);
        for (int i = 0; i < count; i++) {
            if (batch.length - pos < RECORD_HEADER_LENGTH) {
                throw new IllegalArgumentException(
                        "order slot batch record header truncated");
            }
            int length = readInt(batch, pos);
            pos += RECORD_HEADER_LENGTH;
            if (length < 0 || length > batch.length - pos) {
                throw new IllegalArgumentException(
                        "invalid order slot batch payload length: " + length);
            }
            messages.add(OrderIngressCodec.decode(batch, pos, length));
            pos += length;
        }
        if (pos != batch.length) {
            throw new IllegalArgumentException(
                    "order slot batch has trailing bytes: " + (batch.length - pos));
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
        ByteBuffer out = ByteBuffer.wrap(target, 0, length).order(ByteOrder.BIG_ENDIAN);
        out.putInt(MAGIC);
        out.putShort(VERSION);
        out.putInt(slot);
        out.put(lane.code());
        out.putLong(sequence);
        out.putInt(count);
        for (int i = 0; i < count; i++) {
            byte[] payload = payloads.get(i);
            out.putInt(payload.length);
            out.put(payload);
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

    private static List<Record> readRecords(ByteBuffer in) {
        int count = in.getInt();
        if (count < 1 || count > MAX_RECORDS) {
            throw new IllegalArgumentException(
                    "invalid order slot batch record count: " + count);
        }
        if (count > in.remaining() / RECORD_HEADER_LENGTH) {
            throw new IllegalArgumentException(
                    "invalid order slot batch record count: " + count);
        }
        List<Record> records = new ArrayList<>(count);
        for (int i = 0; i < count; i++) {
            if (in.remaining() < RECORD_HEADER_LENGTH) {
                throw new IllegalArgumentException(
                        "order slot batch record header truncated");
            }
            int length = in.getInt();
            if (length < 0 || length > in.remaining()) {
                throw new IllegalArgumentException(
                        "invalid order slot batch payload length: " + length);
            }
            byte[] payload = new byte[length];
            in.get(payload);
            records.add(new Record(payload));
        }
        return records;
    }
}
