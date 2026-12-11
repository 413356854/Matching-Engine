package com.me.seq.protocol;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;

/**
 * 在线接收路径的原始 WAL 帧：4 字节大端长度前缀 + {@link WalRecordCodec} 编码的 payload。
 *
 * <p>序列号模块收到 Aeron 帧后只需要：
 * <ul>
 *   <li>校验前缀、头、CRC；</li>
 *   <li>读 module / recordType / linkType / opSeq / linkSeq 用于路由和索引；</li>
 *   <li>写入接收方文件时把 logSeq 补进头里并重算 CRC。</li>
 * </ul>
 * 不需要解码 body、也不需要按 {@link WalRecord} 重新编码。因此本类只保存原始字节和
 * 头字段，{@link #assignLogSeq(long)} 直接在原地 patch logSeq + CRC，省掉在线路径上
 * 的一次 payload 拷贝和一次 body 解析。
 *
 * <p>{@code frame} 由本对象独占；解析后不再被 Aeron term buffer 引用。
 * 写入顺序仍由 {@link WalRecordCodec} 的格式定义，本类不改变线格式。
 */
public final class RawWalRecord {

    /** 帧前缀：4 字节大端 payload 长度。 */
    public static final int PREFIX_BYTES = Integer.BYTES;

    private final byte[] frame;
    private final int payloadLength;
    private final int module;
    private final int recordType;
    private final int linkType;
    private final long opSeq;
    private final long linkSeq;
    private final int bodyLength;
    private long logSeq;
    /** body 首字节的 inputRef kind：1=Kafka，2=Peer，3=Admin。 */
    private final int inputKind;
    private final int kafkaTopicId;
    private final int kafkaPartition;
    private final long kafkaOffset;
    private final int peerFromModule;
    private final int peerFromLinkType;
    private final long peerFromLinkSeq;

    private RawWalRecord(byte[] frame, int payloadLength, int module, int recordType,
                         int linkType, long opSeq, long linkSeq, int bodyLength, long logSeq,
                         InputRefFields input) {
        this.frame = frame;
        this.payloadLength = payloadLength;
        this.module = module;
        this.recordType = recordType;
        this.linkType = linkType;
        this.opSeq = opSeq;
        this.linkSeq = linkSeq;
        this.bodyLength = bodyLength;
        this.logSeq = logSeq;
        this.inputKind = input.kind;
        this.kafkaTopicId = input.topicId;
        this.kafkaPartition = input.partition;
        this.kafkaOffset = input.offset;
        this.peerFromModule = input.fromModule;
        this.peerFromLinkType = input.fromLinkType;
        this.peerFromLinkSeq = input.fromLinkSeq;
    }

    /** body 里 inputRef 的定位字段；ORDER 索引只依赖这些值。 */
    private record InputRefFields(int kind, int topicId, int partition, long offset,
                                  int fromModule, int fromLinkType, long fromLinkSeq) {

        static final InputRefFields EMPTY = new InputRefFields(0, 0, 0, 0L, 0, 0, 0L);
    }

    /**
     * 解析并校验一帧 {@code 4 字节长度前缀 + WAL payload}。
     *
     * @throws IllegalArgumentException 前缀 / 头 / 长度非法
     * @throws WalRecordCodec.CrcException CRC 不匹配
     */
    public static RawWalRecord parse(byte[] frame) {
        if (frame == null) {
            throw new IllegalArgumentException("WAL frame is null");
        }
        if (frame.length < PREFIX_BYTES + SeqProtocol.WAL_HEADER_LEN) {
            throw new IllegalArgumentException("WAL frame too short: " + frame.length);
        }
        int payloadLength = frame.length - PREFIX_BYTES;
        int prefix = ((frame[0] & 0xFF) << 24)
                | ((frame[1] & 0xFF) << 16)
                | ((frame[2] & 0xFF) << 8)
                | (frame[3] & 0xFF);
        if (prefix != payloadLength) {
            throw new IllegalArgumentException("WAL length mismatch: prefix=" + prefix
                    + ", frame=" + frame.length);
        }

        int base = PREFIX_BYTES;
        ByteBuffer buffer = ByteBuffer.wrap(frame).order(ByteOrder.LITTLE_ENDIAN);
        if (buffer.getInt(base) != SeqProtocol.WAL_MAGIC) {
            throw new IllegalArgumentException("bad WAL magic");
        }
        int version = Short.toUnsignedInt(buffer.getShort(base + 4));
        if (version != SeqProtocol.VERSION) {
            throw new IllegalArgumentException("unsupported WAL version: " + version);
        }
        int headerLen = Short.toUnsignedInt(buffer.getShort(base + 6));
        if (headerLen != SeqProtocol.WAL_HEADER_LEN) {
            throw new IllegalArgumentException("bad WAL headerLen: " + headerLen);
        }
        int bodyLength = buffer.getInt(base + 28);
        if (bodyLength < 0
                || bodyLength > SeqProtocol.MAX_RECORD_BYTES - SeqProtocol.WAL_HEADER_LEN) {
            throw new IllegalArgumentException("bad WAL bodyLen: " + bodyLength);
        }
        if (SeqProtocol.WAL_HEADER_LEN + bodyLength != payloadLength) {
            throw new IllegalArgumentException("WAL record length mismatch: expected "
                    + (SeqProtocol.WAL_HEADER_LEN + bodyLength) + ", got " + payloadLength);
        }
        int storedCrc = buffer.getInt(base + 32);
        int actualCrc = Crc32c.compute(frame, base, 32, frame, base + 36, 8 + bodyLength);
        if (storedCrc != actualCrc) {
            throw new WalRecordCodec.CrcException("WAL CRC mismatch: stored="
                    + Integer.toUnsignedString(storedCrc) + ", actual="
                    + Integer.toUnsignedString(actualCrc));
        }

        int module = frame[base + 8] & 0xFF;
        int recordType = frame[base + 9] & 0xFF;
        int linkType = frame[base + 10] & 0xFF;
        long opSeq = buffer.getLong(base + 12);
        long linkSeq = buffer.getLong(base + 20);
        long logSeq = buffer.getLong(base + 36);
        InputRefFields input = parseInputRef(buffer, base + SeqProtocol.WAL_HEADER_LEN,
                bodyLength);
        return new RawWalRecord(frame, payloadLength, module, recordType, linkType,
                opSeq, linkSeq, bodyLength, logSeq, input);
    }

    /**
     * 解析 body 首部 inputRef 的定位字段（不解析 outputs）。
     *
     * <p>与 {@link WalRecordCodec} 的 body 布局一致：kind(1) + 字段。Kafka 需要
     * topicId(4)/partition(4)/offset(8)，Peer 需要 fromModule(1)/fromLinkType(1)/
     * fromLinkSeq(8)/elementIndex(4)/elementCount(4)，Admin 为 recordId(8)+linkSeq(8)。
     */
    private static InputRefFields parseInputRef(ByteBuffer buffer, int bodyStart,
                                                int bodyLength) {
        if (bodyLength < 1) {
            throw new IllegalArgumentException("WAL body has no inputRef: bodyLength=0");
        }
        int kind = buffer.get(bodyStart) & 0xFF;
        return switch (kind) {
            case 1 -> {
                if (bodyLength < 1 + 4 + 4 + 8) {
                    throw new IllegalArgumentException(
                            "kafka inputRef truncated: bodyLength=" + bodyLength);
                }
                yield new InputRefFields(kind,
                        buffer.getInt(bodyStart + 1),
                        buffer.getInt(bodyStart + 5),
                        buffer.getLong(bodyStart + 9),
                        0, 0, 0L);
            }
            case 2 -> {
                if (bodyLength < 1 + 1 + 1 + 8 + 4 + 4) {
                    throw new IllegalArgumentException(
                            "peer inputRef truncated: bodyLength=" + bodyLength);
                }
                yield new InputRefFields(kind, 0, 0, 0L,
                        buffer.get(bodyStart + 1) & 0xFF,
                        buffer.get(bodyStart + 2) & 0xFF,
                        buffer.getLong(bodyStart + 3));
            }
            case 3 -> {
                if (bodyLength < 1 + 8 + 8) {
                    throw new IllegalArgumentException(
                            "admin inputRef truncated: bodyLength=" + bodyLength);
                }
                yield new InputRefFields(kind, 0, 0, 0L, 0, 0, 0L);
            }
            default -> throw new IllegalArgumentException("unknown inputRef kind: " + kind);
        };
    }

    /**
     * 把一条完整 {@link WalRecord} 编码成带前缀的原始帧。
     * 仅用于测试 / 非热路径；在线路径直接 {@link #parse(byte[])} Aeron 收到的字节。
     */
    public static RawWalRecord of(WalRecord record) {
        if (record == null) {
            throw new IllegalArgumentException("WAL record is null");
        }
        int payloadLength = WalRecordCodec.encodedLength(record);
        byte[] frame = new byte[PREFIX_BYTES + payloadLength];
        frame[0] = (byte) (payloadLength >>> 24);
        frame[1] = (byte) (payloadLength >>> 16);
        frame[2] = (byte) (payloadLength >>> 8);
        frame[3] = (byte) payloadLength;
        WalRecordCodec.encode(record, frame, PREFIX_BYTES);
        return parse(frame);
    }

    /**
     * 写入接收方文件前补上日志序号：原地写 logSeq（payload+36）并重算 CRC（payload+32）。
     * 只做一次 CRC 计算，不复制 payload。
     */
    public void assignLogSeq(long logSeq) {
        if (logSeq < 0) {
            throw new IllegalArgumentException("logSeq must be >= 0: " + logSeq);
        }
        int base = PREFIX_BYTES;
        frame[base + 36] = (byte) logSeq;
        frame[base + 37] = (byte) (logSeq >>> 8);
        frame[base + 38] = (byte) (logSeq >>> 16);
        frame[base + 39] = (byte) (logSeq >>> 24);
        frame[base + 40] = (byte) (logSeq >>> 32);
        frame[base + 41] = (byte) (logSeq >>> 40);
        frame[base + 42] = (byte) (logSeq >>> 48);
        frame[base + 43] = (byte) (logSeq >>> 56);
        int crc = Crc32c.compute(frame, base, 32, frame, base + 36, 8 + bodyLength);
        frame[base + 32] = (byte) crc;
        frame[base + 33] = (byte) (crc >>> 8);
        frame[base + 34] = (byte) (crc >>> 16);
        frame[base + 35] = (byte) (crc >>> 24);
        this.logSeq = logSeq;
    }

    /** 带 4 字节长度前缀的完整帧；写入时原样写盘。 */
    public byte[] frame() {
        return frame;
    }

    public int payloadLength() {
        return payloadLength;
    }

    public int module() {
        return module;
    }

    public int recordType() {
        return recordType;
    }

    public int linkType() {
        return linkType;
    }

    public long opSeq() {
        return opSeq;
    }

    public long linkSeq() {
        return linkSeq;
    }

    public long logSeq() {
        return logSeq;
    }

    /**
     * 转成 ORDER 模块 WAL 索引项；不支持的 inputRef（Admin）返回 {@code null}。
     *
     * <p>Kafka 输入使用 {@link OrderWalIndexEntry#LINK_KAFKA} + topic/partition/offset；
     * 对端输入使用冻结回执 linkType，源记录带 Aeron 输出时用 {@code ..._DONE} 变体
     * （单行即可判定完成），不再需要额外的 flags 字段。
     */
    public OrderWalIndexEntry toOrderIndexEntry() {
        return switch (inputKind) {
            case 1 -> new OrderWalIndexEntry(opSeq, OrderWalIndexEntry.LINK_KAFKA, 0L,
                    kafkaTopicId, kafkaPartition, kafkaOffset);
            case 2 -> new OrderWalIndexEntry(opSeq, peerIndexLinkType(), peerFromLinkSeq,
                    0, 0, 0L);
            default -> null;
        };
    }

    /**
     * 对端输入的索引 linkType：基础类型 + 完成变体。
     * 源 WAL 记录带 Aeron 输出（linkType != 0）时使用 {@code ..._DONE}。
     */
    private int peerIndexLinkType() {
        boolean completed = linkType != 0;
        if (peerFromLinkType == LinkType.FREEZE_ACK.id()) {
            return completed ? OrderWalIndexEntry.LINK_FREEZE_ACK_DONE
                    : OrderWalIndexEntry.LINK_FREEZE_ACK;
        }
        if (peerFromLinkType == LinkType.SETTLE_ACK.id()) {
            return completed ? OrderWalIndexEntry.LINK_SETTLE_ACK_DONE
                    : OrderWalIndexEntry.LINK_SETTLE_ACK;
        }
        return peerFromLinkType;
    }
}
