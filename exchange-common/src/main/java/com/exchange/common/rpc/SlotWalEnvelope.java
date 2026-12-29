package com.exchange.common.rpc;

import java.util.ArrayList;
import java.util.Arrays;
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

    /**
     * 复用式零拷贝解码结果：记录是入站信封字节数组内的 {@code (offset, length)} 切片，不复制
     * payload、不创建 {@link Record} 列表，offsets/lengths 数组与 sources 列表逐消息复用。
     * 非线程安全；每个 Account Slot 消费线程持有独立实例并逐消息调用
     * {@link #decode(byte[], int)}。
     */
    public static final class DecodedView {
        private byte[] source;
        private int slot;
        private long sequence;
        private int recordCount;
        private int[] recordOffsets = new int[16];
        private int[] recordLengths = new int[16];
        private final List<SourceProgress> sources = new ArrayList<>();

        /**
         * 解码 {@code envelope[0, length)} 并写入本视图（复用内部数组）；返回 {@code this}。
         * 支持当前 v4 批次信封、v3 旧批次信封与 v1 旧单条信封，校验语义与
         * {@link SlotWalEnvelope#decode(byte[])} 一致。
         */
        public DecodedView decode(byte[] envelope, int length) {
            if (envelope == null || length < 4 + 2 + 4 || length > envelope.length) {
                throw new IllegalArgumentException(
                        "slot WAL envelope too short: " + (envelope == null ? 0 : length));
            }
            recordCount = 0;
            sources.clear();
            int p = 0;
            int magic = BigEndianBytes.getInt(envelope, p);
            p += Integer.BYTES;
            short version = BigEndianBytes.getShort(envelope, p);
            p += Short.BYTES;
            int slotValue = BigEndianBytes.getInt(envelope, p);
            p += Integer.BYTES;
            if (magic != MAGIC) {
                throw new IllegalArgumentException(
                        "invalid slot WAL envelope magic: 0x" + Integer.toHexString(magic));
            }
            if (version == LEGACY_SINGLE_VERSION) {
                if (length < HEADER_LENGTH) {
                    throw new IllegalArgumentException(
                            "slot WAL envelope too short: " + length);
                }
                long seq = BigEndianBytes.getLong(envelope, p);
                if (slotValue < 0 || seq < 0L) {
                    throw new IllegalArgumentException(
                            "invalid slot WAL envelope fields: slot=" + slotValue
                                    + " sequence=" + seq);
                }
                ensureRecordCapacity(1);
                recordOffsets[0] = HEADER_LENGTH;
                recordLengths[0] = length - HEADER_LENGTH;
                recordCount = 1;
                source = envelope;
                slot = slotValue;
                sequence = seq;
                return this;
            }
            if (version != VERSION && version != LEGACY_BATCH_VERSION) {
                throw new IllegalArgumentException(
                        "unsupported slot WAL envelope version: " + version);
            }
            if (slotValue < 0) {
                throw new IllegalArgumentException(
                        "invalid slot WAL envelope slot: " + slotValue);
            }
            if (length - p < Long.BYTES + Integer.BYTES) {
                throw new IllegalArgumentException(
                        "slot WAL batch envelope missing sequence or record count");
            }
            long seq = BigEndianBytes.getLong(envelope, p);
            p += Long.BYTES;
            if (seq < 0L) {
                throw new IllegalArgumentException(
                        "invalid slot WAL batch envelope sequence: " + seq);
            }
            if (version == VERSION) {
                if (length - p < Integer.BYTES) {
                    throw new IllegalArgumentException(
                            "slot WAL batch envelope missing source progress count");
                }
                int sourceCount = BigEndianBytes.getInt(envelope, p);
                p += Integer.BYTES;
                if (sourceCount < 0
                        || sourceCount > (length - p) / SOURCE_ENTRY_LENGTH) {
                    throw new IllegalArgumentException(
                            "invalid slot WAL batch source progress count: " + sourceCount);
                }
                for (int i = 0; i < sourceCount; i++) {
                    int orderSlot = BigEndianBytes.getInt(envelope, p);
                    p += Integer.BYTES;
                    byte laneCode = envelope[p++];
                    long sourceSequence = BigEndianBytes.getLong(envelope, p);
                    p += Long.BYTES;
                    sources.add(new SourceProgress(
                            orderSlot, OrderSlotBatchCodec.Lane.fromCode(laneCode),
                            sourceSequence));
                }
            }
            if (length - p < Integer.BYTES) {
                throw new IllegalArgumentException("slot WAL envelope truncated");
            }
            int count = BigEndianBytes.getInt(envelope, p);
            p += Integer.BYTES;
            if (count <= 0) {
                throw new IllegalArgumentException(
                        "invalid slot WAL batch record count: " + count);
            }
            if (count > (length - p) / RECORD_HEADER_LENGTH) {
                throw new IllegalArgumentException(
                        "invalid slot WAL batch record count: " + count);
            }
            ensureRecordCapacity(count);
            for (int i = 0; i < count; i++) {
                if (length - p < RECORD_HEADER_LENGTH) {
                    throw new IllegalArgumentException(
                            "slot WAL batch record header truncated");
                }
                int payloadLength = BigEndianBytes.getInt(envelope, p);
                p += RECORD_HEADER_LENGTH;
                if (payloadLength < 0 || payloadLength > length - p) {
                    throw new IllegalArgumentException(
                            "invalid slot WAL record payload length: " + payloadLength);
                }
                recordOffsets[i] = p;
                recordLengths[i] = payloadLength;
                p += payloadLength;
            }
            if (p != length) {
                throw new IllegalArgumentException(
                        "slot WAL batch envelope has trailing bytes: " + (length - p));
            }
            source = envelope;
            slot = slotValue;
            sequence = seq;
            recordCount = count;
            return this;
        }

        private void ensureRecordCapacity(int count) {
            if (count > recordOffsets.length) {
                int capacity = Math.max(count, recordOffsets.length * 2);
                recordOffsets = Arrays.copyOf(recordOffsets, capacity);
                recordLengths = Arrays.copyOf(recordLengths, capacity);
            }
        }

        /** 最近一次解码的入站信封数组（切片偏移的基准数组）。 */
        public byte[] source() {
            return source;
        }

        public int slot() {
            return slot;
        }

        public long sequence() {
            return sequence;
        }

        public int recordCount() {
            return recordCount;
        }

        /** 第 {@code index} 条记录在 {@link #source()} 中的起始偏移。 */
        public int recordOffset(int index) {
            return recordOffsets[index];
        }

        /** 第 {@code index} 条记录的字节长度。 */
        public int recordLength(int index) {
            return recordLengths[index];
        }

        /** 本批复用的来源进度列表（每次 decode 先清空）。 */
        public List<SourceProgress> sources() {
            return sources;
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
        int length = encodedBatchLength(slot, sequence, payloads, sources);
        byte[] bytes = new byte[length];
        writeBatch(bytes, length, slot, sequence, payloads, sources);
        return bytes;
    }

    /** 编码所需精确字节数（含头、来源进度与各记录长度前缀），供复用缓冲按需扩容。 */
    public static int encodedBatchLength(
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
        for (SourceProgress source : sources) {
            if (source == null) {
                throw new IllegalArgumentException("source must not be null");
            }
        }
        for (byte[] payload : payloads) {
            if (payload == null) {
                throw new IllegalArgumentException("payload must not be null");
            }
            encodedBytes += RECORD_HEADER_LENGTH + payload.length;
        }
        if (encodedBytes > Integer.MAX_VALUE) {
            throw new IllegalArgumentException("batch too large: " + encodedBytes);
        }
        return (int) encodedBytes;
    }

    /** 把批量信封编码进调用方复用缓冲，返回写入长度（不分配信封数组）。 */
    public static int encodeBatchInto(
            int slot, long sequence, List<byte[]> payloads,
            List<SourceProgress> sources, byte[] target) {
        int length = encodedBatchLength(slot, sequence, payloads, sources);
        if (target == null || target.length < length) {
            throw new IllegalArgumentException(
                    "slot WAL batch encode target too small: required=" + length
                            + (target == null ? "" : ", capacity=" + target.length));
        }
        writeBatch(target, length, slot, sequence, payloads, sources);
        return length;
    }

    /**
     * 切片版编码长度计算：payload 为一段连续缓冲 {@code payloadData} 中由
     * {@code payloadOffsets[i] .. payloadOffsets[i + 1]} 划定的 {@code payloadCount} 条记录
     * （不复制、不构造 {@code List<byte[]>}）。编码结果与
     * {@link #encodedBatchLength(int, long, List, List)} 完全一致。
     */
    public static int encodedBatchLength(
            int slot, long sequence, byte[] payloadData, int[] payloadOffsets, int payloadCount,
            List<SourceProgress> sources) {
        if (sequence < 0L) {
            throw new IllegalArgumentException("sequence must be >= 0: " + sequence);
        }
        if (slot < 0) {
            throw new IllegalArgumentException("slot must be >= 0: " + slot);
        }
        if (payloadData == null || payloadOffsets == null || payloadCount <= 0) {
            throw new IllegalArgumentException("payloads must not be empty");
        }
        if (sources == null) {
            throw new IllegalArgumentException("sources must not be null");
        }
        if (payloadOffsets.length < payloadCount + 1) {
            throw new IllegalArgumentException(
                    "payload offsets too short: count=" + payloadCount
                            + " available=" + payloadOffsets.length);
        }
        long encodedBytes = SOURCE_HEADER_LENGTH
                + (long) sources.size() * SOURCE_ENTRY_LENGTH;
        for (SourceProgress source : sources) {
            if (source == null) {
                throw new IllegalArgumentException("source must not be null");
            }
        }
        for (int i = 0; i < payloadCount; i++) {
            int start = payloadOffsets[i];
            int end = payloadOffsets[i + 1];
            if (start < 0 || end < start || end > payloadData.length) {
                throw new IllegalArgumentException(
                        "invalid payload slice: index=" + i + " start=" + start
                                + " end=" + end + " length=" + payloadData.length);
            }
            encodedBytes += RECORD_HEADER_LENGTH + (long) (end - start);
        }
        if (encodedBytes > Integer.MAX_VALUE) {
            throw new IllegalArgumentException("batch too large: " + encodedBytes);
        }
        return (int) encodedBytes;
    }

    /** 把切片批量信封编码进调用方复用缓冲，返回写入长度（不分配信封数组/不复制 payload）。 */
    public static int encodeBatchInto(
            int slot, long sequence, byte[] payloadData, int[] payloadOffsets, int payloadCount,
            List<SourceProgress> sources, byte[] target) {
        int length = encodedBatchLength(
                slot, sequence, payloadData, payloadOffsets, payloadCount, sources);
        if (target == null || target.length < length) {
            throw new IllegalArgumentException(
                    "slot WAL batch encode target too small: required=" + length
                            + (target == null ? "" : ", capacity=" + target.length));
        }
        writeBatch(
                target, length, slot, sequence, payloadData, payloadOffsets, payloadCount, sources);
        return length;
    }

    private static void writeBatch(
            byte[] target, int length, int slot, long sequence,
            byte[] payloadData, int[] payloadOffsets, int payloadCount,
            List<SourceProgress> sources) {
        int p = 0;
        BigEndianBytes.putInt(target, p, MAGIC);
        p += Integer.BYTES;
        BigEndianBytes.putShort(target, p, VERSION);
        p += Short.BYTES;
        BigEndianBytes.putInt(target, p, slot);
        p += Integer.BYTES;
        BigEndianBytes.putLong(target, p, sequence);
        p += Long.BYTES;
        BigEndianBytes.putInt(target, p, sources.size());
        p += Integer.BYTES;
        for (SourceProgress source : sources) {
            BigEndianBytes.putInt(target, p, source.orderSlot());
            p += Integer.BYTES;
            target[p++] = source.lane().code();
            BigEndianBytes.putLong(target, p, source.sequence());
            p += Long.BYTES;
        }
        BigEndianBytes.putInt(target, p, payloadCount);
        p += Integer.BYTES;
        for (int i = 0; i < payloadCount; i++) {
            int start = payloadOffsets[i];
            int end = payloadOffsets[i + 1];
            int payloadLength = end - start;
            BigEndianBytes.putInt(target, p, payloadLength);
            p += Integer.BYTES;
            System.arraycopy(payloadData, start, target, p, payloadLength);
            p += payloadLength;
        }
    }

    private static void writeBatch(
            byte[] target, int length, int slot, long sequence,
            List<byte[]> payloads, List<SourceProgress> sources) {
        int p = 0;
        BigEndianBytes.putInt(target, p, MAGIC);
        p += Integer.BYTES;
        BigEndianBytes.putShort(target, p, VERSION);
        p += Short.BYTES;
        BigEndianBytes.putInt(target, p, slot);
        p += Integer.BYTES;
        BigEndianBytes.putLong(target, p, sequence);
        p += Long.BYTES;
        BigEndianBytes.putInt(target, p, sources.size());
        p += Integer.BYTES;
        for (SourceProgress source : sources) {
            BigEndianBytes.putInt(target, p, source.orderSlot());
            p += Integer.BYTES;
            target[p++] = source.lane().code();
            BigEndianBytes.putLong(target, p, source.sequence());
            p += Long.BYTES;
        }
        BigEndianBytes.putInt(target, p, payloads.size());
        p += Integer.BYTES;
        for (byte[] payload : payloads) {
            BigEndianBytes.putInt(target, p, payload.length);
            p += Integer.BYTES;
            System.arraycopy(payload, 0, target, p, payload.length);
            p += payload.length;
        }
    }

    public static Envelope decode(byte[] envelope) {
        if (envelope == null || envelope.length < 4 + 2 + 4) {
            throw new IllegalArgumentException(
                    "slot WAL envelope too short: " + (envelope == null ? 0 : envelope.length));
        }
        int p = 0;
        int magic = BigEndianBytes.getInt(envelope, p);
        p += Integer.BYTES;
        short version = BigEndianBytes.getShort(envelope, p);
        p += Short.BYTES;
        int slot = BigEndianBytes.getInt(envelope, p);
        p += Integer.BYTES;
        if (magic != MAGIC) {
            throw new IllegalArgumentException(
                    "invalid slot WAL envelope magic: 0x" + Integer.toHexString(magic));
        }
        if (version == LEGACY_SINGLE_VERSION) {
            return decodeLegacySingle(envelope, slot);
        }
        if (version != VERSION && version != LEGACY_BATCH_VERSION) {
            throw new IllegalArgumentException(
                    "unsupported slot WAL envelope version: " + version);
        }
        if (slot < 0) {
            throw new IllegalArgumentException("invalid slot WAL envelope slot: " + slot);
        }
        if (envelope.length - p < Long.BYTES + Integer.BYTES) {
            throw new IllegalArgumentException(
                    "slot WAL batch envelope missing sequence or record count");
        }
        long sequence = BigEndianBytes.getLong(envelope, p);
        p += Long.BYTES;
        if (sequence < 0L) {
            throw new IllegalArgumentException(
                    "invalid slot WAL batch envelope sequence: " + sequence);
        }
        List<SourceProgress> sources = List.of();
        if (version == VERSION) {
            if (envelope.length - p < Integer.BYTES) {
                throw new IllegalArgumentException(
                        "slot WAL batch envelope missing source progress count");
            }
            int sourceCount = BigEndianBytes.getInt(envelope, p);
            p += Integer.BYTES;
            if (sourceCount < 0
                    || sourceCount > (envelope.length - p) / SOURCE_ENTRY_LENGTH) {
                throw new IllegalArgumentException(
                        "invalid slot WAL batch source progress count: " + sourceCount);
            }
            sources = new ArrayList<>(sourceCount);
            for (int i = 0; i < sourceCount; i++) {
                int orderSlot = BigEndianBytes.getInt(envelope, p);
                p += Integer.BYTES;
                byte laneCode = envelope[p++];
                long sourceSequence = BigEndianBytes.getLong(envelope, p);
                p += Long.BYTES;
                sources.add(new SourceProgress(
                        orderSlot, OrderSlotBatchCodec.Lane.fromCode(laneCode),
                        sourceSequence));
            }
        }
        if (envelope.length - p < Integer.BYTES) {
            throw new IllegalArgumentException("slot WAL envelope truncated");
        }
        int count = BigEndianBytes.getInt(envelope, p);
        p += Integer.BYTES;
        if (count <= 0) {
            throw new IllegalArgumentException(
                    "invalid slot WAL batch record count: " + count);
        }
        if (count > (envelope.length - p) / RECORD_HEADER_LENGTH) {
            throw new IllegalArgumentException(
                    "invalid slot WAL batch record count: " + count);
        }
        List<Record> records = new ArrayList<>(count);
        for (int i = 0; i < count; i++) {
            if (envelope.length - p < RECORD_HEADER_LENGTH) {
                throw new IllegalArgumentException("slot WAL batch record header truncated");
            }
            int length = BigEndianBytes.getInt(envelope, p);
            p += RECORD_HEADER_LENGTH;
            if (length < 0 || length > envelope.length - p) {
                throw new IllegalArgumentException(
                        "invalid slot WAL record payload length: " + length);
            }
            byte[] payload = new byte[length];
            System.arraycopy(envelope, p, payload, 0, length);
            p += length;
            records.add(new Record(payload));
        }
        if (p != envelope.length) {
            throw new IllegalArgumentException(
                    "slot WAL batch envelope has trailing bytes: " + (envelope.length - p));
        }
        return new Envelope(slot, sequence, records, sources);
    }

    private static Envelope decodeLegacySingle(byte[] envelope, int slot) {
        if (envelope.length < HEADER_LENGTH) {
            throw new IllegalArgumentException(
                    "slot WAL envelope too short: " + envelope.length);
        }
        long sequence = BigEndianBytes.getLong(envelope, 4 + 2 + 4);
        if (slot < 0 || sequence < 0L) {
            throw new IllegalArgumentException(
                    "invalid slot WAL envelope fields: slot=" + slot + " sequence=" + sequence);
        }
        byte[] payload = new byte[envelope.length - HEADER_LENGTH];
        System.arraycopy(envelope, HEADER_LENGTH, payload, 0, payload.length);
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
