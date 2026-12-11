package com.me.seq.server;

import com.me.seq.protocol.ControlMessage;
import com.me.seq.protocol.MsgType;
import com.me.seq.protocol.Status;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;

/** 控制消息体编解码（小端）。 */
public final class ServerMessages {

    private ServerMessages() {
    }

    public static ControlMessage control(MsgType type, long writerEpoch,
                                         long correlationId, byte[] body) {
        return new ControlMessage(type.id(), 0, writerEpoch, correlationId, body);
    }

    public static byte[] walAck(long opSeq, long durableOpSeq, Status status, int contentCrc) {
        ByteBuffer buffer = buffer(24);
        buffer.putLong(opSeq);
        buffer.putLong(durableOpSeq);
        buffer.put((byte) status.id());
        buffer.putShort((short) 0);
        buffer.put((byte) 0);
        buffer.putInt(contentCrc);
        return buffer.array();
    }

    public static AppendResult decodeWalAck(byte[] body) {
        ByteBuffer buffer = wrap(body);
        long opSeq = buffer.getLong();
        long durableOpSeq = buffer.getLong();
        Status status = Status.fromId(buffer.get() & 0xFF);
        buffer.getShort();
        buffer.get();
        int crc = buffer.getInt();
        return new AppendResult(opSeq, durableOpSeq, status, crc);
    }

    public static byte[] epochReq(byte module, long requestedEpoch) {
        ByteBuffer buffer = buffer(9);
        buffer.put(module);
        buffer.putLong(requestedEpoch);
        return buffer.array();
    }

    public static byte[] epochResp(long grantedEpoch, Status status) {
        ByteBuffer buffer = buffer(9);
        buffer.putLong(grantedEpoch);
        buffer.put((byte) status.id());
        return buffer.array();
    }

    public static byte[] watermarkReq(byte module, byte linkType) {
        return new byte[]{module, linkType};
    }

    public static byte[] watermarkResp(long durableLinkSeq, long durableOpSeq,
                                       long peerSnapshotRecv, int state) {
        ByteBuffer buffer = buffer(25);
        buffer.putLong(durableLinkSeq);
        buffer.putLong(durableOpSeq);
        buffer.putLong(peerSnapshotRecv);
        buffer.put((byte) state);
        return buffer.array();
    }

    public static byte[] readReq(byte module, long fromOpSeq, int maxBytes, int maxRecords) {
        ByteBuffer buffer = buffer(17);
        buffer.put(module);
        buffer.putLong(fromOpSeq);
        buffer.putInt(maxBytes);
        buffer.putInt(maxRecords);
        return buffer.array();
    }

    /** 按 (linkType, linkSeq) 闭区间读取链路参数块。 */
    public static byte[] readLinkReq(byte module, byte linkType, long fromLinkSeq,
                                     long toLinkSeq, int maxBytes, int maxRecords) {
        ByteBuffer buffer = buffer(26);
        buffer.put(module);
        buffer.put(linkType);
        buffer.putLong(fromLinkSeq);
        buffer.putLong(toLinkSeq);
        buffer.putInt(maxBytes);
        buffer.putInt(maxRecords);
        return buffer.array();
    }

    /** 读取 ORDER 模块 order-opseq-* 索引：fromOpSeq + 限额。 */
    public static byte[] readOrderIndexReq(byte module, long fromOpSeq, int maxBytes,
                                           int maxRecords) {
        ByteBuffer buffer = buffer(17);
        buffer.put(module);
        buffer.putLong(fromOpSeq);
        buffer.putInt(maxBytes);
        buffer.putInt(maxRecords);
        return buffer.array();
    }

    /** 按 logSeq 续读；字段布局与 {@link #readReq} 相同，游标语义不同。 */
    public static byte[] readLogReq(byte module, long fromLogSeq, int maxBytes, int maxRecords) {
        ByteBuffer buffer = buffer(17);
        buffer.put(module);
        buffer.putLong(fromLogSeq);
        buffer.putInt(maxBytes);
        buffer.putInt(maxRecords);
        return buffer.array();
    }

    public static byte[] barrierReq(byte module, long appliedOpSeq) {
        ByteBuffer buffer = buffer(9);
        buffer.put(module);
        buffer.putLong(appliedOpSeq);
        return buffer.array();
    }

    public static byte[] barrierResp(long appliedOpSeq, long durableOpSeq, Status status) {
        ByteBuffer buffer = buffer(17);
        buffer.putLong(appliedOpSeq);
        buffer.putLong(durableOpSeq);
        buffer.put((byte) status.id());
        return buffer.array();
    }

    public static byte[] lookupReq(byte module, byte linkType, long linkSeq) {
        ByteBuffer buffer = buffer(10);
        buffer.put(module);
        buffer.put(linkType);
        buffer.putLong(linkSeq);
        return buffer.array();
    }

    public static byte[] lookupResp(long opSeq, byte[] record) {
        ByteBuffer header = buffer(9 + (record == null ? 0 : record.length));
        header.putLong(opSeq);
        header.put((byte) (record == null ? 0 : 1));
        if (record != null) {
            header.put(record);
        }
        return header.array();
    }

    public static byte[] healthReq(byte module) {
        return new byte[]{module};
    }

    public static byte[] healthResp(int state, long lastOpSeq, long durableOpSeq,
                                    long freeBytes, long epoch) {
        ByteBuffer buffer = buffer(33);
        buffer.put((byte) state);
        buffer.putLong(lastOpSeq);
        buffer.putLong(durableOpSeq);
        buffer.putLong(freeBytes);
        buffer.putLong(epoch);
        return buffer.array();
    }

    public static byte[] wmReport(byte module, byte linkType, long appliedRecvSeq,
                                  long snapshotRecvSeq, long epoch) {
        ByteBuffer buffer = buffer(26);
        buffer.put(module);
        buffer.put(linkType);
        buffer.putLong(appliedRecvSeq);
        buffer.putLong(snapshotRecvSeq);
        buffer.putLong(epoch);
        return buffer.array();
    }

    public static byte[] publishedReport(byte module, int laneId, long publishedOpSeq,
                                         long epoch) {
        ByteBuffer buffer = buffer(21);
        buffer.put(module);
        buffer.putInt(laneId);
        buffer.putLong(publishedOpSeq);
        buffer.putLong(epoch);
        return buffer.array();
    }

    public static ByteBuffer wrap(byte[] body) {
        return ByteBuffer.wrap(body).order(ByteOrder.LITTLE_ENDIAN);
    }

    private static ByteBuffer buffer(int size) {
        return ByteBuffer.allocate(size).order(ByteOrder.LITTLE_ENDIAN);
    }
}
