package com.exchange.wal;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Objects;

/**
 * 队列消息 WAL 的批次记录：WAL Ring 传递、文件写入与备份回放的最小单元。
 *
 * <p>序列号按批次记录分配：整个批次只有一个 {@code sequence}（该批次在所属 Order/Account
 * WAL 中的批次序列号），批次内的每条业务消息不再单独分配序列号。</p>
 *
 * <pre>
 *   { sequence, recordCount, records, typeSource, slotSource }
 * </pre>
 *
 * <ul>
 *   <li>{@code sequence}：该批次的 WAL 序列号（文件/环形队列/下游信封共用同一个号）；</li>
 *   <li>{@code records}：批次内的原始业务消息 payload 列表，按批内执行/落盘顺序排列；</li>
 *   <li>{@code recordCount}：记录总数，等于 {@code records.size()}；</li>
 *   <li>{@code typeSource}：来源类型（Order insert/update lane 或 Account 命令流）；</li>
 *   <li>{@code slotSource}：该批次所属的 WAL Slot（Order WAL 为 Order Slot，Account WAL
 *       为 Account Slot）。</li>
 * </ul>
 *
 * <p>除既有的 {@code List<byte[]>} 形态外，Account 消费热路径可用
 * {@link #ofPayload(long, int, TypeSource, WalBatchPayload)} 直接携带批级连续缓冲与切片
 * 偏移（{@link #recordBuffer(int)}/{@link #recordOffset(int)}/{@link #recordLength(int)}），
 * 写盘编解码与下游分发按切片读取，不复制逐条 payload 数组；{@link #records()} 仅为兼容
 * 冷路径（备份/回放/测试）按需复制出独立字节数组。</p>
 *
 * <p>{@link TypeSource#LEGACY_MESSAGE} 只用于读取旧单条帧以及测试/工具的单条便捷写入；
 * 生产链路写入的批次一律是 {@code ORDER_INSERT}/{@code ORDER_UPDATE}/{@code ACCOUNT}。</p>
 */
public final class WalBatchRecord {

    /** WAL 批次的来源类型。 */
    public enum TypeSource {
        /** 旧单条帧/单条便捷写入，不参与生产批次流转。 */
        LEGACY_MESSAGE((byte) 0),
        /** Order WAL insert lane：Gateway 新单（newOrder）。 */
        ORDER_INSERT((byte) 1),
        /** Order WAL update lane：冻结回执 freezeAck + 撤单 cancelOrder。 */
        ORDER_UPDATE((byte) 2),
        /** Account WAL：freeze / release / settleFill / deposit 等账户命令。 */
        ACCOUNT((byte) 3);

        private final byte code;

        TypeSource(byte code) {
            this.code = code;
        }

        public byte code() {
            return code;
        }

        public static TypeSource fromCode(byte code) {
            for (TypeSource type : values()) {
                if (type.code == code) {
                    return type;
                }
            }
            throw new IllegalArgumentException("invalid WAL batch typeSource: " + code);
        }

        /** 该来源类型是否可以出现在指定 kind 的 WAL 文件中。 */
        public boolean supports(MessageWalKind kind) {
            return switch (this) {
                case LEGACY_MESSAGE -> true;
                case ORDER_INSERT, ORDER_UPDATE -> kind == MessageWalKind.ORDER;
                case ACCOUNT -> kind == MessageWalKind.ACCOUNT;
            };
        }
    }

    private final long sequence;
    private final int slotSource;
    private final TypeSource typeSource;
    /** 非切片形态（Order lane / 文件解码 / 测试）；与 {@link #payload} 二选一。 */
    private final List<byte[]> records;
    /** Account 热路径切片形态；非空时 {@link #records} 为 null。 */
    private final WalBatchPayload payload;
    /** 切片形态下按需物化的独立字节数组列表（仅冷路径调用 records() 时生成）。 */
    private List<byte[]> materializedRecords;

    public WalBatchRecord(
            long sequence,
            int slotSource,
            TypeSource typeSource,
            List<byte[]> records) {
        if (sequence <= 0L) {
            throw new IllegalArgumentException("sequence must be > 0: " + sequence);
        }
        if (slotSource < 0) {
            throw new IllegalArgumentException("slotSource must be >= 0: " + slotSource);
        }
        if (typeSource == null) {
            throw new IllegalArgumentException("typeSource must not be null");
        }
        if (records == null || records.isEmpty()) {
            throw new IllegalArgumentException("batch records must not be empty");
        }
        List<byte[]> copied = List.copyOf(records);
        for (byte[] record : copied) {
            if (record == null) {
                throw new IllegalArgumentException("batch record payload must not be null");
            }
        }
        if (typeSource == TypeSource.LEGACY_MESSAGE && copied.size() != 1) {
            throw new IllegalArgumentException(
                    "LEGACY_MESSAGE batch must contain exactly one record: " + copied.size());
        }
        this.sequence = sequence;
        this.slotSource = slotSource;
        this.typeSource = typeSource;
        this.records = copied;
        this.payload = null;
    }

    private WalBatchRecord(
            long sequence,
            int slotSource,
            TypeSource typeSource,
            WalBatchPayload payload) {
        if (sequence <= 0L) {
            throw new IllegalArgumentException("sequence must be > 0: " + sequence);
        }
        if (slotSource < 0) {
            throw new IllegalArgumentException("slotSource must be >= 0: " + slotSource);
        }
        if (typeSource == null) {
            throw new IllegalArgumentException("typeSource must not be null");
        }
        if (payload == null || payload.count() <= 0) {
            throw new IllegalArgumentException("batch payload must not be empty");
        }
        if (typeSource == TypeSource.LEGACY_MESSAGE && payload.count() != 1) {
            throw new IllegalArgumentException(
                    "LEGACY_MESSAGE batch must contain exactly one record: " + payload.count());
        }
        this.sequence = sequence;
        this.slotSource = slotSource;
        this.typeSource = typeSource;
        this.records = null;
        this.payload = payload;
    }

    /** 由批次序列号、来源与记录列表构造批次。 */
    public static WalBatchRecord of(
            long sequence,
            int slotSource,
            TypeSource typeSource,
            List<byte[]> records) {
        return new WalBatchRecord(sequence, slotSource, typeSource, records);
    }

    /** 由批次序列号、来源与批级连续切片缓冲构造批次（Account WAL 热路径，零逐条数组）。 */
    public static WalBatchRecord ofPayload(
            long sequence,
            int slotSource,
            TypeSource typeSource,
            WalBatchPayload payload) {
        return new WalBatchRecord(sequence, slotSource, typeSource, payload);
    }

    /** 单条便捷入口（等价于只含一条记录的批次，来源标记为 LEGACY_MESSAGE）。 */
    public static WalBatchRecord single(long sequence, int slotSource, byte[] payload) {
        if (payload == null) {
            throw new IllegalArgumentException("payload must not be null");
        }
        return new WalBatchRecord(
                sequence, slotSource, TypeSource.LEGACY_MESSAGE, List.of(payload));
    }

    public long sequence() {
        return sequence;
    }

    public int slotSource() {
        return slotSource;
    }

    public TypeSource typeSource() {
        return typeSource;
    }

    public int recordCount() {
        return payload != null ? payload.count() : records.size();
    }

    /** 切片形态的批级缓冲；列表形态返回 {@code null}。 */
    public WalBatchPayload payload() {
        return payload;
    }

    /**
     * 第 {@code index} 条记录字节所在数组；列表形态返回记录数组本身，切片形态返回批级连续
     * 缓冲，配合 {@link #recordOffset(int)} / {@link #recordLength(int)} 使用。
     */
    public byte[] recordBuffer(int index) {
        if (records != null) {
            byte[] record = records.get(index);
            return record;
        }
        return payload.data();
    }

    /** 第 {@code index} 条记录在 {@link #recordBuffer(int)} 中的起始偏移。 */
    public int recordOffset(int index) {
        if (records != null) {
            records.get(index);
            return 0;
        }
        return payload.offsets()[index];
    }

    /** 第 {@code index} 条记录的字节长度。 */
    public int recordLength(int index) {
        if (records != null) {
            return records.get(index).length;
        }
        int[] offsets = payload.offsets();
        return offsets[index + 1] - offsets[index];
    }

    /**
     * 释放本批次持有的读取引用（仅切片形态生效）：WAL Slot writer 消费/清空 Ring 事件以及
     * 下游分发读取完成后各调用一次；列表形态无引用计数，调用为空操作。
     */
    public void release() {
        WalBatchPayload batchPayload = payload;
        if (batchPayload != null) {
            batchPayload.release();
        }
    }

    /**
     * 记录列表视图。列表形态直接返回不可变列表；切片形态按需复制出每条独立字节数组（仅
     * 兼容冷路径调用，热路径编解码请使用切片访问方法以避免逐条分配）。
     */
    public synchronized List<byte[]> records() {
        if (records != null) {
            return records;
        }
        if (materializedRecords == null) {
            int count = payload.count();
            byte[] data = payload.data();
            int[] offsets = payload.offsets();
            List<byte[]> copied = new ArrayList<>(count);
            for (int i = 0; i < count; i++) {
                int start = offsets[i];
                int length = offsets[i + 1] - start;
                copied.add(Arrays.copyOfRange(data, start, start + length));
            }
            materializedRecords = List.copyOf(copied);
        }
        return materializedRecords;
    }

    /**
     * 展开为逐条 {@link WalRecord} 视图（所有记录共享该批次的 {@code sequence}，事件类型固定为
     * {@link MessageWalWriter#EVENT_MESSAGE}），便于按逐条语义应用状态机的调用方使用。
     * 批内记录不再有各自的序列号。
     */
    public List<WalRecord> flattenedRecords() {
        int count = recordCount();
        List<WalRecord> flattened = new ArrayList<>(count);
        if (records != null) {
            for (byte[] record : records) {
                flattened.add(new WalRecord(sequence, MessageWalWriter.EVENT_MESSAGE, record));
            }
            return flattened;
        }
        for (int i = 0; i < count; i++) {
            byte[] buffer = recordBuffer(i);
            int offset = recordOffset(i);
            int length = recordLength(i);
            byte[] copy = Arrays.copyOfRange(buffer, offset, offset + length);
            flattened.add(new WalRecord(sequence, MessageWalWriter.EVENT_MESSAGE, copy));
        }
        return flattened;
    }

    /**
     * 是否为同一批次内容。逐一比较 sequence、slotSource、typeSource、recordCount 与每条
     * payload 的字节内容，用于重复批次的一致性校验。
     */
    public boolean sameContent(WalBatchRecord other) {
        if (other == null) {
            return false;
        }
        if (this == other) {
            return true;
        }
        if (sequence != other.sequence
                || slotSource != other.slotSource
                || typeSource != other.typeSource
                || recordCount() != other.recordCount()) {
            return false;
        }
        int count = recordCount();
        for (int i = 0; i < count; i++) {
            int length = recordLength(i);
            if (length != other.recordLength(i)) {
                return false;
            }
            byte[] left = recordBuffer(i);
            int leftOffset = recordOffset(i);
            byte[] right = other.recordBuffer(i);
            int rightOffset = other.recordOffset(i);
            if (!Arrays.equals(
                    left, leftOffset, leftOffset + length,
                    right, rightOffset, rightOffset + length)) {
                return false;
            }
        }
        return true;
    }

    @Override
    public boolean equals(Object other) {
        if (this == other) {
            return true;
        }
        if (!(other instanceof WalBatchRecord that)) {
            return false;
        }
        return sameContent(that);
    }

    @Override
    public int hashCode() {
        return Objects.hash(sequence, slotSource, typeSource, recordCount());
    }

    @Override
    public String toString() {
        return "WalBatchRecord[sequence=" + sequence
                + ", slotSource=" + slotSource
                + ", typeSource=" + typeSource
                + ", recordCount=" + recordCount() + ']';
    }
}
