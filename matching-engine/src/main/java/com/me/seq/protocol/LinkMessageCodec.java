package com.me.seq.protocol;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;

/** 链路消息编解码。头 56B；CRC 覆盖 payload。 */
public final class LinkMessageCodec {

    private LinkMessageCodec() {
    }

    public static byte[] encode(LinkMessage message) {
        int total = SeqProtocol.LINK_HEADER_LEN + message.payload().length;
        ByteBuffer buffer = ByteBuffer.allocate(total).order(ByteOrder.LITTLE_ENDIAN);
        buffer.putInt(0, SeqProtocol.LINK_MAGIC);
        buffer.putShort(4, (short) SeqProtocol.VERSION);
        buffer.putShort(6, (short) SeqProtocol.LINK_HEADER_LEN);
        buffer.put(8, (byte) message.fromModule());
        buffer.put(9, (byte) message.linkType());
        buffer.putShort(10, (short) message.flags());
        buffer.putLong(12, message.fromSeq());
        buffer.putLong(20, message.opSeq());
        buffer.putInt(28, message.elementIndex());
        buffer.putInt(32, message.elementCount());
        buffer.putInt(36, message.payload().length);
        buffer.putInt(40, Crc32c.compute(message.payload()));
        buffer.putInt(44, 0);
        buffer.putLong(48, message.fromEpoch());
        buffer.position(SeqProtocol.LINK_HEADER_LEN);
        buffer.put(message.payload());
        return buffer.array();
    }

    public static LinkMessage decode(byte[] data) {
        if (data == null || data.length < SeqProtocol.LINK_HEADER_LEN) {
            throw new IllegalArgumentException("not enough bytes for link header");
        }
        ByteBuffer buffer = ByteBuffer.wrap(data).order(ByteOrder.LITTLE_ENDIAN);
        if (buffer.getInt(0) != SeqProtocol.LINK_MAGIC) {
            throw new IllegalArgumentException("bad link magic");
        }
        int version = Short.toUnsignedInt(buffer.getShort(4));
        if (version != SeqProtocol.VERSION) {
            throw new IllegalArgumentException("unsupported link version: " + version);
        }
        int headerLen = Short.toUnsignedInt(buffer.getShort(6));
        if (headerLen != SeqProtocol.LINK_HEADER_LEN) {
            throw new IllegalArgumentException("bad link headerLen: " + headerLen);
        }
        int payloadLen = buffer.getInt(36);
        if (payloadLen < 0 || payloadLen > SeqProtocol.MAX_PAYLOAD_BYTES) {
            throw new IllegalArgumentException("bad link payloadLen: " + payloadLen);
        }
        int total = headerLen + payloadLen;
        if (data.length != total) {
            throw new IllegalArgumentException("link length mismatch: expected " + total
                    + ", got " + data.length);
        }
        int storedCrc = buffer.getInt(40);
        byte[] payload = new byte[payloadLen];
        System.arraycopy(data, headerLen, payload, 0, payloadLen);
        int actualCrc = Crc32c.compute(payload);
        if (storedCrc != actualCrc) {
            throw new IllegalArgumentException("link CRC mismatch: stored="
                    + Integer.toUnsignedString(storedCrc) + ", actual="
                    + Integer.toUnsignedString(actualCrc));
        }
        return new LinkMessage(
                buffer.get(8) & 0xFF,
                buffer.get(9) & 0xFF,
                Short.toUnsignedInt(buffer.getShort(10)),
                buffer.getLong(12),
                buffer.getLong(20),
                buffer.getInt(28),
                buffer.getInt(32),
                buffer.getLong(48),
                payload);
    }
}
