package com.me.seq.protocol;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;

/** WAL 记录编解码。小端；CRC32C 覆盖 [0,36) || [40,48) || body。 */
public final class WalRecordCodec {

    private static final int MAX_HEADERS = 1024;
    private static final int MAX_OUTPUTS = 4096;

    private WalRecordCodec() {
    }

    public static byte[] encode(WalRecord record) {
        int bodyLen = bodyLength(record);
        int total = SeqProtocol.WAL_HEADER_LEN + bodyLen;
        if (total > SeqProtocol.MAX_RECORD_BYTES) {
            throw new IllegalArgumentException("WAL record too large: " + total);
        }
        byte[] out = new byte[total];
        Writer writer = new Writer(out, 0);
        writer.i32(SeqProtocol.WAL_MAGIC);
        writer.u16(SeqProtocol.VERSION);
        writer.u16(SeqProtocol.WAL_HEADER_LEN);
        writer.u8(record.module());
        writer.u8(record.recordType());
        writer.u8(record.linkType());
        writer.u8(record.flags());
        writer.i32(0);
        writer.i64(record.opSeq());
        writer.i64(record.linkSeq());
        writer.i32(bodyLen);
        writer.i32(0);
        writer.i64(record.writerEpoch());
        writeBody(record, writer);
        int crc = Crc32c.compute(out, 0, 36, out, 40, 8 + bodyLen);
        ByteBuffer.wrap(out).order(ByteOrder.LITTLE_ENDIAN).putInt(36, crc);
        return out;
    }

    /** 从头里读出完整记录长度；不足头或头非法时抛异常。 */
    public static int totalLength(byte[] data) {
        if (data == null || data.length < SeqProtocol.WAL_HEADER_LEN) {
            throw new IllegalArgumentException("not enough bytes for WAL header: "
                    + (data == null ? 0 : data.length));
        }
        ByteBuffer buffer = ByteBuffer.wrap(data).order(ByteOrder.LITTLE_ENDIAN);
        if (buffer.getInt(0) != SeqProtocol.WAL_MAGIC) {
            throw new IllegalArgumentException("bad WAL magic");
        }
        int headerLen = Short.toUnsignedInt(buffer.getShort(6));
        if (headerLen != SeqProtocol.WAL_HEADER_LEN) {
            throw new IllegalArgumentException("bad WAL headerLen: " + headerLen);
        }
        int bodyLen = buffer.getInt(32);
        if (bodyLen < 0 || bodyLen > SeqProtocol.MAX_RECORD_BYTES - SeqProtocol.WAL_HEADER_LEN) {
            throw new IllegalArgumentException("bad WAL bodyLen: " + bodyLen);
        }
        return headerLen + bodyLen;
    }

    public static WalRecord decode(byte[] data) {
        int total = totalLength(data);
        if (data.length != total) {
            throw new IllegalArgumentException("WAL record length mismatch: expected " + total
                    + ", got " + data.length);
        }
        ByteBuffer buffer = ByteBuffer.wrap(data).order(ByteOrder.LITTLE_ENDIAN);
        int version = Short.toUnsignedInt(buffer.getShort(4));
        if (version != SeqProtocol.VERSION) {
            throw new IllegalArgumentException("unsupported WAL version: " + version);
        }
        int module = buffer.get(8) & 0xFF;
        int recordType = buffer.get(9) & 0xFF;
        int linkType = buffer.get(10) & 0xFF;
        int flags = buffer.get(11) & 0xFF;
        long opSeq = buffer.getLong(16);
        long linkSeq = buffer.getLong(24);
        int bodyLen = buffer.getInt(32);
        int storedCrc = buffer.getInt(36);
        long writerEpoch = buffer.getLong(40);

        int actualCrc = Crc32c.compute(data, 0, 36, data, 40, 8 + bodyLen);
        if (storedCrc != actualCrc) {
            throw new CrcException("WAL CRC mismatch: stored=" + Integer.toUnsignedString(storedCrc)
                    + ", actual=" + Integer.toUnsignedString(actualCrc));
        }

        buffer.position(SeqProtocol.WAL_HEADER_LEN);
        InputRef inputRef = decodeInputRef(buffer);
        int inputHash = buffer.getInt();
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
        return new WalRecord(module, recordType, linkType, flags, opSeq, linkSeq,
                writerEpoch, inputRef, inputHash, outputs);
    }

    // ------------------------------------------------------------------
    // encode
    // ------------------------------------------------------------------

    private static int bodyLength(WalRecord record) {
        long length = inputRefLength(record.inputRef()) + 4L + 2L;
        for (WalOutput output : record.outputs()) {
            length += outputLength(output);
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
            for (WalOutputHeader header : kafka.headers()) {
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
        writer.i32(record.inputHash());
        writer.u16(record.outputs().size());
        for (WalOutput output : record.outputs()) {
            writer.u8(output.kind());
            if (output instanceof KafkaWalOutput kafka) {
                writer.i32(kafka.topicId());
                writer.i32(kafka.partition());
                writer.i32(kafka.recordIndex());
                writer.u16(kafka.headers().size());
                for (WalOutputHeader header : kafka.headers()) {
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
        private final byte[] out;
        private int position;

        private Writer(byte[] out, int position) {
            this.out = out;
            this.position = position;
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
