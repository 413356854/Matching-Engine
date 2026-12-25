package com.exchange.wal;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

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
 * <p>{@link TypeSource#LEGACY_MESSAGE} 只用于读取旧单条帧以及测试/工具的单条便捷写入；
 * 生产链路写入的批次一律是 {@code ORDER_INSERT}/{@code ORDER_UPDATE}/{@code ACCOUNT}。</p>
 */
public record WalBatchRecord(
        long sequence,
        int slotSource,
        TypeSource typeSource,
        List<byte[]> records) {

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

    public WalBatchRecord {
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
        records = List.copyOf(records);
        for (byte[] record : records) {
            if (record == null) {
                throw new IllegalArgumentException("batch record payload must not be null");
            }
        }
        if (typeSource == TypeSource.LEGACY_MESSAGE && records.size() != 1) {
            throw new IllegalArgumentException(
                    "LEGACY_MESSAGE batch must contain exactly one record: " + records.size());
        }
    }

    /** 由批次序列号、来源与记录列表构造批次。 */
    public static WalBatchRecord of(
            long sequence,
            int slotSource,
            TypeSource typeSource,
            List<byte[]> records) {
        return new WalBatchRecord(sequence, slotSource, typeSource, records);
    }

    /** 单条便捷入口（等价于只含一条记录的批次，来源标记为 LEGACY_MESSAGE）。 */
    public static WalBatchRecord single(long sequence, int slotSource, byte[] payload) {
        if (payload == null) {
            throw new IllegalArgumentException("payload must not be null");
        }
        return new WalBatchRecord(
                sequence, slotSource, TypeSource.LEGACY_MESSAGE, List.of(payload));
    }

    public int recordCount() {
        return records.size();
    }

    /**
     * 展开为逐条 {@link WalRecord} 视图（所有记录共享该批次的 {@code sequence}，事件类型固定为
     * {@link MessageWalWriter#EVENT_MESSAGE}），便于按逐条语义应用状态机的调用方使用。
     * 批内记录不再有各自的序列号。
     */
    public List<WalRecord> flattenedRecords() {
        List<WalRecord> flattened = new ArrayList<>(records.size());
        for (byte[] payload : records) {
            flattened.add(new WalRecord(sequence, MessageWalWriter.EVENT_MESSAGE, payload));
        }
        return flattened;
    }

    /**
     * 是否为同一批次内容。除记录元素类型拥有独立引用外，逐一比较 sequence、slotSource、
     * typeSource、recordCount 与每条 payload 的字节内容，用于重复批次的一致性校验。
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
                || records.size() != other.records.size()) {
            return false;
        }
        for (int i = 0; i < records.size(); i++) {
            if (!Arrays.equals(records.get(i), other.records.get(i))) {
                return false;
            }
        }
        return true;
    }
}
