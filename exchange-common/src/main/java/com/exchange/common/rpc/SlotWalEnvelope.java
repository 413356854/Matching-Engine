package com.exchange.common.rpc;

import java.nio.BufferUnderflowException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.ArrayList;
import java.util.List;

/**
 * Account Slot 队列的 WAL 分发批量信封：一个消息体携带该 Account Slot 的一批业务命令
 * （默认每批最多 1000 条）。序列号按**批次记录**分配：整个信封只有一个 {@code sequence}
 * （该批次在所属 Account Slot WAL 中的批次序列号），记录列表内不再逐条带序列号。Order
 * Slot 分 lane 入口使用 {@link OrderSlotBatchCodec} 的单列表 insert/update 格式。
 *
 * <p>WAL 模块为每个 Account Slot 维护一个批次序列号 {@code AtomicLong}，按目标队列顺序为
 * 每个批次取一个号，再把该序列号与原始 payload 列表一起发给 Account Slot 队列。消费者先
 * 解封装，再把每条记录的 {@link Record#payload()} 交给 {@code AccountCommandCodec} 解码。
 * v4 信封还携带本批命令对应的 Order 来源进度（orderSlot/lane/sequence）：Account Slot
 * 完成本批后更新自己的 applied 水位。</p>
 *
 * <pre>
 * batch := magic:int(0x57414C45) | version:short(4) | slot:int | sequence:long
 *          | sourceCount:int | sourceCount × (orderSlot:int | lane:byte | sequence:long)
 *          | recordCount:int | recordCount × (payloadLength:int | payload)
 * legacy single := magic:int(0x57414C45) | version:short(1) | slot:int | sequence:long | payload
 * </pre>
 */
public final class SlotWalEnvelope {

    /** "WALE" */
    public static final int MAGIC = 0x57414C45;
    /** 批次信封版本（批次级 sequence，记录列表无逐条序列号）。 */
    public static final short VERSION = 4;
    /** 兼容旧版（无来源进度）的批次信封版本。 */
    public static final short LEGACY_BATCH_VERSION = 3;
    /** 兼容旧单条信封版本。 */
    public static final short LEGACY_SINGLE_VERSION = 1;
    /** 旧单条信封固定头长度（magic | version | slot | sequence）。 */
    public static final int HEADER_LENGTH = 4 + 2 + 4 + 8;
    /** 批量信封固定头长度（magic | version | slot | sequence | recordCount）。 */
    public static final int BATCH_HEADER_LENGTH = 4 + 2 + 4 + 8 + 4;
    /** v4 来源数量字段 + 来源头基础长度（不含来源条目）。 */
    public static final int SOURCE_HEADER_LENGTH = BATCH_HEADER_LENGTH + Integer.BYTES;
    /** 单个来源进度条目长度：orderSlot | lane | sequence。 */
    public static final int SOURCE_ENTRY_LENGTH = Integer.BYTES + 1 + Long.BYTES;
    /** 批量信封内单条记录头长度：payloadLength（不再逐条存序列号）。 */
    public static final int RECORD_HEADER_LENGTH = Integer.BYTES;

    /** 批量信封中的一条记录：只有原始业务消息 payload。 */
    public record Record(byte[] payload) {
        public Record {
            if (payload == null) {
                throw new IllegalArgumentException("payload must not be null");
            }
        }
    }

    /** 本批命令产生的 Order 来源进度：Order 输入批的 Slot、lane 与批次 sequence。 */
    public record SourceProgress(
            int orderSlot, OrderSlotBatchCodec.Lane lane, long sequence) {
        public SourceProgress {
            if (orderSlot < 0) {
                throw new IllegalArgumentException("orderSlot must be >= 0: " + orderSlot);
            }
            if (lane == null) {
                throw new IllegalArgumentException("lane must not be null");
            }
            if (sequence < 0L) {
                throw new IllegalArgumentException("sequence must be >= 0: " + sequence);
            }
        }
    }

    /** 解封装后的内容：目标 Slot、批次序列号、记录列表与 Order 来源进度。 */
    public record Envelope(
            int slot, long sequence, List<Record> records, List<SourceProgress> sources) {
        public Envelope(int slot, long sequence, List<Record> records) {
            this(slot, sequence, records, List.of());
        }

        public Envelope {
            if (slot < 0) {
                throw new IllegalArgumentException("slot must be >= 0: " + slot);
            }
            if (sequence < 0L) {
                throw new IllegalArgumentException("sequence must be >= 0: " + sequence);
            }
            if (records == null || records.isEmpty()) {
                throw new IllegalArgumentException("records must not be empty");
            }
            records = List.copyOf(records);
            if (sources == null) {
                throw new IllegalArgumentException("sources must not be null");
            }
            sources = List.copyOf(sources);
        }

        public int recordCount() {
            return records.size();
        }
    }

    private SlotWalEnvelope() {
    }

    /** 单条兼容入口：编码为一个只含一条记录的批量信封（sequence 为该批次的序列号）。 */
    public static byte[] encode(long sequence, int slot, byte[] payload) {
        if (payload == null) {
            throw new IllegalArgumentException("payload must not be null");
        }
        return encodeBatch(slot, sequence, List.of(payload));
    }

    /**
     * 编码一个批量信封。整个批次只携带一个 {@code sequence}，批内记录不逐条带序列号。
     *
     * @param slot      目标 Slot
     * @param sequence  该批次的批次序列号
     * @param payloads  原始业务消息列表，不能为空
     */
    public static byte[] encodeBatch(
            int slot, long sequence, List<byte[]> payloads) {
        return encodeBatch(slot, sequence, payloads, List.of());
    }

    /** 编码带 Order 来源进度的 v4 批量信封。 */
    public static byte[] encodeBatch(
            int slot, long sequence, List<byte[]> payloads,
            List<SourceProgress> sources) {
        if (sequence < 0L) {
            throw new IllegalArgumentException("sequence must be >= 0: " + sequence);
        }
        if (slot < 0) {
            throw new IllegalArgumentException("slot must be >= 0: " + slot);
        }
        if (payloads == null || payloads.isEmpty()) {
            throw new IllegalArgumentException("payloads must not be empty");
        }
        if (sources == null) {
            throw new IllegalArgumentException("sources must not be null");
        }
        long encodedBytes = SOURCE_HEADER_LENGTH
                + (long) sources.size() * SOURCE_ENTRY_LENGTH;
        for (byte[] payload : payloads) {
            if (payload == null) {
                throw new IllegalArgumentException("payload must not be null");
            }
            encodedBytes += RECORD_HEADER_LENGTH + payload.length;
        }
        if (encodedBytes > Integer.MAX_VALUE) {
            throw new IllegalArgumentException("batch too large: " + encodedBytes);
        }
        byte[] bytes = new byte[(int) encodedBytes];
        ByteBuffer out = ByteBuffer.wrap(bytes).order(ByteOrder.BIG_ENDIAN);
        out.putInt(MAGIC);
        out.putShort(VERSION);
        out.putInt(slot);
        out.putLong(sequence);
        out.putInt(sources.size());
        for (SourceProgress source : sources) {
            if (source == null) {
                throw new IllegalArgumentException("source must not be null");
            }
            out.putInt(source.orderSlot());
            out.put(source.lane().code());
            out.putLong(source.sequence());
        }
        out.putInt(payloads.size());
        for (byte[] payload : payloads) {
            out.putInt(payload.length);
            out.put(payload);
        }
        return bytes;
    }

    public static Envelope decode(byte[] envelope) {
        if (envelope == null || envelope.length < 4 + 2 + 4) {
            throw new IllegalArgumentException(
                    "slot WAL envelope too short: " + (envelope == null ? 0 : envelope.length));
        }
        try {
            ByteBuffer in = ByteBuffer.wrap(envelope).order(ByteOrder.BIG_ENDIAN);
            int magic = in.getInt();
            short version = in.getShort();
            int slot = in.getInt();
            if (magic != MAGIC) {
                throw new IllegalArgumentException(
                        "invalid slot WAL envelope magic: 0x" + Integer.toHexString(magic));
            }
            if (version == LEGACY_SINGLE_VERSION) {
                return decodeLegacySingle(in, envelope, slot);
            }
            if (version != VERSION && version != LEGACY_BATCH_VERSION) {
                throw new IllegalArgumentException(
                        "unsupported slot WAL envelope version: " + version);
            }
            if (slot < 0) {
                throw new IllegalArgumentException("invalid slot WAL envelope slot: " + slot);
            }
            if (in.remaining() < Long.BYTES + Integer.BYTES) {
                throw new IllegalArgumentException(
                        "slot WAL batch envelope missing sequence or record count");
            }
            long sequence = in.getLong();
            if (sequence < 0L) {
                throw new IllegalArgumentException(
                        "invalid slot WAL batch envelope sequence: " + sequence);
            }
            List<SourceProgress> sources = List.of();
            if (version == VERSION) {
                if (in.remaining() < Integer.BYTES) {
                    throw new IllegalArgumentException(
                            "slot WAL batch envelope missing source progress count");
                }
                int sourceCount = in.getInt();
                if (sourceCount < 0
                        || sourceCount > in.remaining() / SOURCE_ENTRY_LENGTH) {
                    throw new IllegalArgumentException(
                            "invalid slot WAL batch source progress count: " + sourceCount);
                }
                sources = new ArrayList<>(sourceCount);
                for (int i = 0; i < sourceCount; i++) {
                    int orderSlot = in.getInt();
                    byte laneCode = in.get();
                    long sourceSequence = in.getLong();
                    sources.add(new SourceProgress(
                            orderSlot, OrderSlotBatchCodec.Lane.fromCode(laneCode),
                            sourceSequence));
                }
            }
            int count = in.getInt();
            if (count <= 0) {
                throw new IllegalArgumentException(
                        "invalid slot WAL batch record count: " + count);
            }
            if (count > in.remaining() / RECORD_HEADER_LENGTH) {
                throw new IllegalArgumentException(
                        "invalid slot WAL batch record count: " + count);
            }
            List<Record> records = new ArrayList<>(count);
            for (int i = 0; i < count; i++) {
                if (in.remaining() < RECORD_HEADER_LENGTH) {
                    throw new IllegalArgumentException("slot WAL batch record header truncated");
                }
                int length = in.getInt();
                if (length < 0 || length > in.remaining()) {
                    throw new IllegalArgumentException(
                            "invalid slot WAL record payload length: " + length);
                }
                byte[] payload = new byte[length];
                in.get(payload);
                records.add(new Record(payload));
            }
            if (in.hasRemaining()) {
                throw new IllegalArgumentException(
                        "slot WAL batch envelope has trailing bytes: " + in.remaining());
            }
            return new Envelope(slot, sequence, records, sources);
        } catch (BufferUnderflowException e) {
            throw new IllegalArgumentException("slot WAL envelope truncated", e);
        }
    }

    private static Envelope decodeLegacySingle(
            ByteBuffer in, byte[] envelope, int slot) {
        if (envelope.length < HEADER_LENGTH) {
            throw new IllegalArgumentException(
                    "slot WAL envelope too short: " + envelope.length);
        }
        long sequence = in.getLong();
        if (slot < 0 || sequence < 0L) {
            throw new IllegalArgumentException(
                    "invalid slot WAL envelope fields: slot=" + slot + " sequence=" + sequence);
        }
        byte[] payload = new byte[in.remaining()];
        in.get(payload);
        return new Envelope(slot, sequence, List.of(new Record(payload)), List.of());
    }

    /** 若 payload 是 WAL envelope 则返回其内容，否则返回 null。 */
    public static Envelope tryDecode(byte[] envelope) {
        if (envelope == null || envelope.length < 4 + 2 + 4) {
            return null;
        }
        try {
            return decode(envelope);
        } catch (IllegalArgumentException e) {
            return null;
        }
    }
}
