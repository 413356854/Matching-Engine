package com.me.seq.protocol;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;

/**
 * ORDER 模块 WAL 索引项：一次输入的定位信息，写入
 * {@code order/order-opseq-<start>-<end>.log}。
 *
 * <p>{@code linkType} 是索引语义枚举（不是原始 WAL 记录的 linkType），同时给出
 * “参数怎么取”和“输入是否完成”：
 * <ul>
 *   <li>{@link #LINK_KAFKA}：Kafka 输入，按 {@code topicId/partition/offset} 取原记录；</li>
 *   <li>{@link #LINK_FREEZE_ACK} / {@link #LINK_SETTLE_ACK}：对端输入，按 {@code linkSeq}
 *       到对应链路文件取参数；单行表示只有 journal（原始执行未完成）；</li>
 *   <li>{@link #LINK_FREEZE_ACK_DONE} / {@link #LINK_SETTLE_ACK_DONE}：对端输入已完整执行
 *       （源 WAL 记录带 Aeron 输出），单行即视为完成；</li>
 *   <li>{@link #LINK_SETTLE_ACK} 目前没有生产者，预留。</li>
 * </ul>
 *
 * <p>对端输入没有清算输出时，完成记录与 journal 的 linkType 都是
 * {@code LINK_FREEZE_ACK}；回放按同 opSeq 的组大小（2 行）识别完成。
 *
 * <p>定长 48 字节，小端；layout：
 * <pre>
 *   0  magic(4)  4 version(1)  5 linkType(1)  6 reserved(2)
 *   8  opSeq(8) 16 linkSeq(8) 24 topicId(4) 28 partition(4) 32 offset(8)
 *   40 crc32c(4, 覆盖 [0,40))  44 reserved(4)
 * </pre>
 */
public record OrderWalIndexEntry(
        long opSeq,
        int linkType,
        long linkSeq,
        int topicId,
        int partition,
        long offset) {

    /** Kafka 输入：按 topicId/partition/offset 取原记录。 */
    public static final int LINK_KAFKA = 8;

    /** 对端冻结回执输入（journal / 无清算输出的完成记录）。 */
    public static final int LINK_FREEZE_ACK = LinkType.FREEZE_ACK.id();

    /** 对端冻结回执输入，已完成且源记录带清算输出（单行即完成）。 */
    public static final int LINK_FREEZE_ACK_DONE = 9;

    /** 预留：对端清算回执输入（暂无生产者）。 */
    public static final int LINK_SETTLE_ACK = LinkType.SETTLE_ACK.id();

    /** 预留：对端清算回执输入，已完成。 */
    public static final int LINK_SETTLE_ACK_DONE = 10;

    /** 一条索引项的固定字节数。 */
    public static final int ENTRY_BYTES = 48;

    private static final int MAGIC = 0x4F524449; // "ORDI"
    private static final int VERSION = 1;
    private static final int CRC_OFFSET = 40;
    private static final int CRC_COVERED_BYTES = 40;

    public OrderWalIndexEntry {
        if (opSeq < 1) {
            throw new IllegalArgumentException("index opSeq must be >= 1: " + opSeq);
        }
        if (linkType < 0) {
            throw new IllegalArgumentException("index linkType must be >= 0: " + linkType);
        }
        if (linkSeq < 0) {
            throw new IllegalArgumentException("index linkSeq must be >= 0: " + linkSeq);
        }
        if (partition < 0) {
            throw new IllegalArgumentException("index partition must be >= 0: " + partition);
        }
        if (offset < 0) {
            throw new IllegalArgumentException("index offset must be >= 0: " + offset);
        }
    }

    public boolean kafka() {
        return linkType == LINK_KAFKA;
    }

    /** 对端输入已完成（源记录带 Aeron 输出）。 */
    public boolean done() {
        return linkType == LINK_FREEZE_ACK_DONE || linkType == LINK_SETTLE_ACK_DONE;
    }

    /** 对端输入是否冻结回执；settle-ack 暂未接入。 */
    public boolean freezeAck() {
        return linkType == LINK_FREEZE_ACK || linkType == LINK_FREEZE_ACK_DONE;
    }

    public byte[] encode() {
        byte[] out = new byte[ENTRY_BYTES];
        ByteBuffer buffer = ByteBuffer.wrap(out).order(ByteOrder.LITTLE_ENDIAN);
        buffer.putInt(MAGIC);
        buffer.put((byte) VERSION);
        buffer.put((byte) linkType);
        buffer.putShort((short) 0);
        buffer.putLong(opSeq);
        buffer.putLong(linkSeq);
        buffer.putInt(topicId);
        buffer.putInt(partition);
        buffer.putLong(offset);
        int crc = Crc32c.compute(out, 0, CRC_COVERED_BYTES);
        buffer.putInt(crc);
        buffer.putInt(0);
        return out;
    }

    /** 从 {@code data[offset, offset+ENTRY_BYTES)} 解码并校验 magic / CRC。 */
    public static OrderWalIndexEntry decode(byte[] data, int offset) {
        if (data == null || offset < 0 || offset + ENTRY_BYTES > data.length) {
            throw new IllegalArgumentException("index entry out of range: offset=" + offset
                    + ", length=" + (data == null ? 0 : data.length));
        }
        ByteBuffer buffer = ByteBuffer.wrap(data, offset, ENTRY_BYTES)
                .order(ByteOrder.LITTLE_ENDIAN);
        int magic = buffer.getInt();
        if (magic != MAGIC) {
            throw new IllegalArgumentException("bad order index magic: "
                    + Integer.toHexString(magic));
        }
        int version = buffer.get() & 0xFF;
        if (version != VERSION) {
            throw new IllegalArgumentException("unsupported order index version: " + version);
        }
        int linkType = buffer.get() & 0xFF;
        buffer.getShort(); // reserved
        long opSeq = buffer.getLong();
        long linkSeq = buffer.getLong();
        int topicId = buffer.getInt();
        int partition = buffer.getInt();
        long offsetValue = buffer.getLong();
        int storedCrc = buffer.getInt();
        int actualCrc = Crc32c.compute(data, offset, CRC_COVERED_BYTES);
        if (storedCrc != actualCrc) {
            throw new IllegalArgumentException("order index CRC mismatch: stored="
                    + Integer.toUnsignedString(storedCrc) + ", actual="
                    + Integer.toUnsignedString(actualCrc));
        }
        return new OrderWalIndexEntry(opSeq, linkType, linkSeq, topicId, partition,
                offsetValue);
    }
}
