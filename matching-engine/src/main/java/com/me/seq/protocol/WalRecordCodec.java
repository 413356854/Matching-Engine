package com.me.seq.protocol;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;

/** WAL 记录编解码。小端；CRC32C 覆盖 [0,32) || [36,44) || body。 */
public final class WalRecordCodec {

    private static final int MAX_HEADERS = 1024;
    private static final int MAX_OUTPUTS = 4096;

    /** Writer 只保存 out/position，按线程复用，避免每条记录一次小对象分配。 */
    private static final ThreadLocal<Writer> WRITER = ThreadLocal.withInitial(Writer::new);

    private WalRecordCodec() {
    }

    public static byte[] encode(WalRecord record) {
        byte[] out = new byte[encodedLength(record)];
        encode(record, out, 0);
        return out;
    }

    /** 编码后记录的总字节数；同时校验记录大小与输出类型。 */
    public static int encodedLength(WalRecord record) {
        int bodyLen = bodyLength(record);
        int total = SeqProtocol.WAL_HEADER_LEN + bodyLen;
        if (total > SeqProtocol.MAX_RECORD_BYTES) {
            throw new IllegalArgumentException("WAL record too large: " + total);
        }
        return total;
    }

    /**
     * 把记录编码到调用方提供的 buffer，避免每条记录分配一个 byte[]。
     * 调用方负责保证 {@code offset + encodedLength(record) <= out.length}。
     */
    public static void encode(WalRecord record, byte[] out, int offset) {
        encode(record, record.logSeq(), out, offset);
    }

    /**
     * 编码时用调用方给定的 {@code logSeq} 覆盖记录里的值；序列号模块写盘时分配
     * accountLogSeq / orderLogSeq 用。其余字段取自 {@code record}。
     */
    public static void encode(WalRecord record, long logSeq, byte[] out, int offset) {
        int bodyLen = bodyLength(record);
        int total = SeqProtocol.WAL_HEADER_LEN + bodyLen;
        if (total > SeqProtocol.MAX_RECORD_BYTES) {
            throw new IllegalArgumentException("WAL record too large: " + total);
        }
        if (offset < 0 || offset > out.length - total) {
            throw new IllegalArgumentException("encode buffer too small: need "
                    + (offset + total) + ", have " + out.length);
        }
        if (logSeq < 0) {
            throw new IllegalArgumentException("logSeq must be >= 0: " + logSeq);
        }
        Writer writer = WRITER.get().reset(out, offset);
        writer.i32(SeqProtocol.WAL_MAGIC);
        writer.u16(SeqProtocol.VERSION);
        writer.u16(SeqProtocol.WAL_HEADER_LEN);
        writer.u8(record.module());
        writer.u8(record.recordType());
        writer.u8(record.linkType());
        writer.u8(0);
        writer.i64(record.opSeq());
        writer.i64(record.linkSeq());
        writer.i32(bodyLen);
        writer.i32(0);
        writer.i64(logSeq);
        writeBody(record, writer);
        // CRC 覆盖除自身（32..35）外的整个头（含 logSeq）与 body。
        int crc = Crc32c.compute(out, offset, 32, out, offset + 36, 8 + bodyLen);
        // 小端写回 CRC；不用 ByteBuffer.wrap，避免每条记录一次临时对象。
        out[offset + 32] = (byte) crc;
        out[offset + 33] = (byte) (crc >>> 8);
        out[offset + 34] = (byte) (crc >>> 16);
        out[offset + 35] = (byte) (crc >>> 24);
    }

    /** 从头里读出完整记录长度；不足头或头非法时抛异常。 */
    public static int totalLength(byte[] data) {
        if (data == null) {
            throw new IllegalArgumentException("not enough bytes for WAL header: 0");
        }
        return totalLength(ByteBuffer.wrap(data));
    }

    /** 从头里读出完整记录长度；offset 相对 buffer 的当前位置。 */
    public static int totalLength(ByteBuffer data) {
        ByteBuffer buffer = data.slice().order(ByteOrder.LITTLE_ENDIAN);
        if (buffer.remaining() < SeqProtocol.WAL_HEADER_LEN) {
            throw new IllegalArgumentException("not enough bytes for WAL header: "
                    + buffer.remaining());
        }
        if (buffer.getInt(0) != SeqProtocol.WAL_MAGIC) {
            throw new IllegalArgumentException("bad WAL magic");
        }
        int headerLen = Short.toUnsignedInt(buffer.getShort(6));
        if (headerLen != SeqProtocol.WAL_HEADER_LEN) {
            throw new IllegalArgumentException("bad WAL headerLen: " + headerLen);
        }
        int bodyLen = buffer.getInt(28);
        if (bodyLen < 0 || bodyLen > SeqProtocol.MAX_RECORD_BYTES - SeqProtocol.WAL_HEADER_LEN) {
            throw new IllegalArgumentException("bad WAL bodyLen: " + bodyLen);
        }
        return headerLen + bodyLen;
    }

    public static WalRecord decode(byte[] data) {
        if (data == null) {
            throw new IllegalArgumentException("not enough bytes for WAL header: 0");
        }
        return decode(ByteBuffer.wrap(data));
    }

    /** 从 {@code data} 当前位置解码一条记录；不复制外层 payload。 */
    public static WalRecord decode(byte[] data, int length) {
        return decode(ByteBuffer.wrap(data, 0, length));
    }

    /**
     * 从 {@link ByteBuffer} 当前位置解码一条记录。buffer 只读，不被保留；
     * 可直接传入 Aeron DirectBuffer 的零拷贝视图。
     */
    public static WalRecord decode(ByteBuffer data) {
        ByteBuffer buffer = data.slice().order(ByteOrder.LITTLE_ENDIAN);
        int total = totalLength(buffer);
        if (buffer.remaining() != total) {
            throw new IllegalArgumentException("WAL record length mismatch: expected " + total
                    + ", got " + buffer.remaining());
        }
        int version = Short.toUnsignedInt(buffer.getShort(4));
        if (version != SeqProtocol.VERSION) {
            throw new IllegalArgumentException("unsupported WAL version: " + version);
        }
        int module = buffer.get(8) & 0xFF;
        int recordType = buffer.get(9) & 0xFF;
        int linkType = buffer.get(10) & 0xFF;
        long opSeq = buffer.getLong(12);
        long linkSeq = buffer.getLong(20);
        int bodyLen = buffer.getInt(28);
        int storedCrc = buffer.getInt(32);
        long logSeq = buffer.getLong(36);

        int actualCrc = Crc32c.compute(buffer, 0, 32, 36, 8 + bodyLen);
        if (storedCrc != actualCrc) {
            throw new CrcException("WAL CRC mismatch: stored=" + Integer.toUnsignedString(storedCrc)
                    + ", actual=" + Integer.toUnsignedString(actualCrc));
        }

        buffer.position(SeqProtocol.WAL_HEADER_LEN);
        InputRef inputRef = decodeInputRef(buffer);
        int outputCount = Short.toUnsignedInt(buffer.getShort());
        if (outputCount > MAX_OUTPUTS) {
            throw new IllegalArgumentException("too many outputs: " + outputCount);
        }
        List<WalOutput> outputs = new ArrayList<>(outputCount);
        for (int i = 0; i < outputCount; i++) {
            outputs.add(decodeOutput(buffer));
        }
        if (buffer.hasRemaining()) {
            throw new IllegalArgumentException("trailing bytes after WAL record: " + buffer.remaining());
        }
        return new WalRecord(module, recordType, linkType, opSeq, linkSeq, logSeq,
                inputRef, outputs);
    }

    // ------------------------------------------------------------------
    // encode
    // ------------------------------------------------------------------

    private static int bodyLength(WalRecord record) {
        long length = inputRefLength(record.inputRef()) + 2L;
        List<WalOutput> outputs = record.outputs();
        for (int i = 0; i < outputs.size(); i++) {
            length += outputLength(outputs.get(i));
            if (length > SeqProtocol.MAX_RECORD_BYTES) {
                throw new IllegalArgumentException("WAL body too large: " + length);
            }
        }
        return (int) length;
    }

    private static int inputRefLength(InputRef inputRef) {
        if (inputRef instanceof KafkaInputRef) {
            return 1 + 4 + 4 + 8;
        }
        if (inputRef instanceof PeerInputRef) {
            return 1 + 1 + 1 + 8 + 4 + 4;
        }
        if (inputRef instanceof AdminInputRef) {
            return 1 + 8 + 8;
        }
        throw new IllegalArgumentException("unknown inputRef: " + inputRef);
    }

    private static int outputLength(WalOutput output) {
        if (output instanceof KafkaWalOutput kafka) {
            long length = 1L + 4 + 4 + 4 + 2;
            List<WalOutputHeader> headers = kafka.headers();
            for (int i = 0; i < headers.size(); i++) {
                WalOutputHeader header = headers.get(i);
                length += 2L + utf8Length(header.name()) + 2L + utf8Length(header.value());
            }
            length += 2L + kafka.key().length + 4L + kafka.value().length;
            if (length > SeqProtocol.MAX_RECORD_BYTES) {
                throw new IllegalArgumentException("kafka output too large: " + length);
            }
            return (int) length;
        }
        if (output instanceof AeronWalOutput aeron) {
            return 1 + 4 + 8 + 4 + 4 + 4 + aeron.payload().length;
        }
        throw new IllegalArgumentException("unknown output: " + output);
    }

    private static int utf8Length(String value) {
        return value.getBytes(StandardCharsets.UTF_8).length;
    }

    private static void writeBody(WalRecord record, Writer writer) {
        InputRef inputRef = record.inputRef();
        writer.u8(inputRef.kind());
        if (inputRef instanceof KafkaInputRef kafka) {
            writer.i32(kafka.topicId());
            writer.i32(kafka.partition());
            writer.i64(kafka.offset());
        } else if (inputRef instanceof PeerInputRef peer) {
            writer.u8(peer.fromModule());
            writer.u8(peer.fromLinkType());
            writer.i64(peer.fromLinkSeq());
            writer.i32(peer.elementIndex());
            writer.i32(peer.elementCount());
        } else if (inputRef instanceof AdminInputRef admin) {
            writer.i64(admin.recordId());
            writer.i64(admin.linkSeq());
        } else {
            throw new IllegalArgumentException("unknown inputRef: " + inputRef);
        }
        List<WalOutput> outputs = record.outputs();
        writer.u16(outputs.size());
        for (int i = 0; i < outputs.size(); i++) {
            WalOutput output = outputs.get(i);
            writer.u8(output.kind());
            if (output instanceof KafkaWalOutput kafka) {
                writer.i32(kafka.topicId());
                writer.i32(kafka.partition());
                writer.i32(kafka.recordIndex());
                List<WalOutputHeader> headers = kafka.headers();
                writer.u16(headers.size());
                for (int h = 0; h < headers.size(); h++) {
                    WalOutputHeader header = headers.get(h);
                    writer.string16(header.name());
                    writer.string16(header.value());
                }
                writer.bytes16(kafka.key());
                writer.bytes32(kafka.value());
            } else if (output instanceof AeronWalOutput aeron) {
                writer.i32(aeron.streamId());
                writer.i64(aeron.linkSeq());
                writer.i32(aeron.elementIndex());
                writer.i32(aeron.elementCount());
                writer.bytes32(aeron.payload());
            } else {
                throw new IllegalArgumentException("unknown output: " + output);
            }
        }
    }

    // ------------------------------------------------------------------
    // decode
    // ------------------------------------------------------------------

    private static InputRef decodeInputRef(ByteBuffer buffer) {
        int kind = requireByte(buffer);
        return switch (kind) {
            case 1 -> new KafkaInputRef(requireInt(buffer), requireInt(buffer), requireLong(buffer));
            case 2 -> new PeerInputRef(requireByte(buffer), requireByte(buffer),
                    requireLong(buffer), requireInt(buffer), requireInt(buffer));
            case 3 -> new AdminInputRef(requireLong(buffer), requireLong(buffer));
            default -> throw new IllegalArgumentException("unknown inputRef kind: " + kind);
        };
    }

    private static WalOutput decodeOutput(ByteBuffer buffer) {
        int kind = requireByte(buffer);
        if (kind == 1) {
            int topicId = requireInt(buffer);
            int partition = requireInt(buffer);
            int recordIndex = requireInt(buffer);
            int headerCount = Short.toUnsignedInt(requireShort(buffer));
            if (headerCount > MAX_HEADERS) {
                throw new IllegalArgumentException("too many headers: " + headerCount);
            }
            List<WalOutputHeader> headers = new ArrayList<>(headerCount);
            for (int i = 0; i < headerCount; i++) {
                headers.add(new WalOutputHeader(readString16(buffer), readString16(buffer)));
            }
            byte[] key = readBytes16(buffer);
            byte[] value = readBytes32(buffer);
            return new KafkaWalOutput(topicId, partition, recordIndex, headers, key, value);
        }
        if (kind == 2) {
            int streamId = requireInt(buffer);
            long linkSeq = requireLong(buffer);
            int elementIndex = requireInt(buffer);
            int elementCount = requireInt(buffer);
            byte[] payload = readBytes32(buffer);
            return new AeronWalOutput(streamId, linkSeq, elementIndex, elementCount, payload);
        }
        throw new IllegalArgumentException("unknown output kind: " + kind);
    }

    private static int requireByte(ByteBuffer buffer) {
        if (buffer.remaining() < 1) {
            throw new IllegalArgumentException("truncated WAL body");
        }
        return buffer.get() & 0xFF;
    }

    private static short requireShort(ByteBuffer buffer) {
        if (buffer.remaining() < 2) {
            throw new IllegalArgumentException("truncated WAL body");
        }
        return buffer.getShort();
    }

    private static int requireInt(ByteBuffer buffer) {
        if (buffer.remaining() < 4) {
            throw new IllegalArgumentException("truncated WAL body");
        }
        return buffer.getInt();
    }

    private static long requireLong(ByteBuffer buffer) {
        if (buffer.remaining() < 8) {
            throw new IllegalArgumentException("truncated WAL body");
        }
        return buffer.getLong();
    }

    private static byte[] readBytes16(ByteBuffer buffer) {
        int length = Short.toUnsignedInt(requireShort(buffer));
        return readBytes(buffer, length);
    }

    private static byte[] readBytes32(ByteBuffer buffer) {
        long unsigned = Integer.toUnsignedLong(requireInt(buffer));
        if (unsigned > SeqProtocol.MAX_RECORD_BYTES) {
            throw new IllegalArgumentException("field too large: " + unsigned);
        }
        return readBytes(buffer, (int) unsigned);
    }

    private static byte[] readBytes(ByteBuffer buffer, int length) {
        if (buffer.remaining() < length) {
            throw new IllegalArgumentException("truncated WAL body: need " + length
                    + ", have " + buffer.remaining());
        }
        byte[] bytes = new byte[length];
        buffer.get(bytes);
        return bytes;
    }

    private static String readString16(ByteBuffer buffer) {
        return new String(readBytes16(buffer), StandardCharsets.UTF_8);
    }

    /** 直接写入 byte[]，避免 ByteArrayOutputStream 的多次拷贝。 */
    private static final class Writer {
        private byte[] out;
        private int position;

        private Writer reset(byte[] out, int position) {
            this.out = out;
            this.position = position;
            return this;
        }

        private void u8(int value) {
            out[position++] = (byte) value;
        }

        private void u16(int value) {
            out[position++] = (byte) value;
            out[position++] = (byte) (value >>> 8);
        }

        private void i32(int value) {
            out[position++] = (byte) value;
            out[position++] = (byte) (value >>> 8);
            out[position++] = (byte) (value >>> 16);
            out[position++] = (byte) (value >>> 24);
        }

        private void i64(long value) {
            for (int shift = 0; shift < 64; shift += 8) {
                out[position++] = (byte) (value >>> shift);
            }
        }

        private void bytes16(byte[] value) {
            u16(value.length);
            System.arraycopy(value, 0, out, position, value.length);
            position += value.length;
        }

        private void bytes32(byte[] value) {
            i32(value.length);
            System.arraycopy(value, 0, out, position, value.length);
            position += value.length;
        }

        private void string16(String value) {
            bytes16(value.getBytes(StandardCharsets.UTF_8));
        }
    }

    /** CRC 校验失败；恢复时按截断处理。 */
    public static final class CrcException extends RuntimeException {
        public CrcException(String message) {
            super(message);
        }
    }
}
