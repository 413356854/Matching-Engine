package com.me.seq.protocol;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;

/** 控制消息编解码。头 28B。 */
public final class ControlMessageCodec {

    private ControlMessageCodec() {
    }

    public static byte[] encode(ControlMessage message) {
        int total = SeqProtocol.CONTROL_HEADER_LEN + message.body().length;
        ByteBuffer buffer = ByteBuffer.allocate(total).order(ByteOrder.LITTLE_ENDIAN);
        buffer.putInt(0, SeqProtocol.CONTROL_MAGIC);
        buffer.putShort(4, (short) SeqProtocol.VERSION);
        buffer.put(6, (byte) message.msgType());
        buffer.put(7, (byte) message.flags());
        buffer.putInt(8, total);
        buffer.putLong(12, message.writerEpoch());
        buffer.putLong(20, message.correlationId());
        buffer.position(SeqProtocol.CONTROL_HEADER_LEN);
        buffer.put(message.body());
        return buffer.array();
    }

    public static ControlMessage decode(byte[] data) {
        if (data == null || data.length < SeqProtocol.CONTROL_HEADER_LEN) {
            throw new IllegalArgumentException("not enough bytes for control header");
        }
        ByteBuffer buffer = ByteBuffer.wrap(data).order(ByteOrder.LITTLE_ENDIAN);
        if (buffer.getInt(0) != SeqProtocol.CONTROL_MAGIC) {
            throw new IllegalArgumentException("bad control magic");
        }
        int version = Short.toUnsignedInt(buffer.getShort(4));
        if (version != SeqProtocol.VERSION) {
            throw new IllegalArgumentException("unsupported control version: " + version);
        }
        int msgType = buffer.get(6) & 0xFF;
        int flags = buffer.get(7) & 0xFF;
        int totalLen = buffer.getInt(8);
        if (totalLen != data.length) {
            throw new IllegalArgumentException("control length mismatch: expected " + totalLen
                    + ", got " + data.length);
        }
        long writerEpoch = buffer.getLong(12);
        long correlationId = buffer.getLong(20);
        byte[] body = new byte[totalLen - SeqProtocol.CONTROL_HEADER_LEN];
        System.arraycopy(data, SeqProtocol.CONTROL_HEADER_LEN, body, 0, body.length);
        return new ControlMessage(msgType, flags, writerEpoch, correlationId, body);
    }
}
