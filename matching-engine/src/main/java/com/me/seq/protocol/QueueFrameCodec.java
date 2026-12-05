package com.me.seq.protocol;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;

/**
 * 把 WAL 记录中的 Aeron 输出还原成线上帧（4 字节大端长度前缀 + payload）。
 *
 * <p>序列号队列同步时，缺口消息不能重新编码（Fory 编码结果不稳定 / 成本高），必须
 * 按 WAL 里保存的原始 payload 重发。本类只做“WAL 输出 → Aeron 帧”的纯数据转换，
 * 供 account / order 的 serviceImpl 在回补缺口时使用。
 */
public final class QueueFrameCodec {

    private QueueFrameCodec() {
    }

    /**
     * 还原一条 WAL 记录对应的单帧 Aeron 消息。
     *
     * <p>当前三条队列（FREEZE / FREEZE_ACK / SETTLE）都是单输出、单元素；出现多输出 /
     * 多分片说明 WAL 被重编码或协议升级，直接失败而不是发出半条消息。
     */
    public static byte[] encode(WalRecord record) {
        if (record.outputs().size() != 1
                || !(record.outputs().get(0) instanceof AeronWalOutput output)) {
            throw new IllegalStateException("queue frame requires exactly one aeron output: "
                    + "module=" + record.module() + ", opSeq=" + record.opSeq()
                    + ", linkType=" + record.linkType() + ", outputs="
                    + record.outputs().size());
        }
        if (output.elementCount() != 1) {
            throw new IllegalStateException("queue frame requires elementCount=1: module="
                    + record.module() + ", opSeq=" + record.opSeq()
                    + ", linkSeq=" + record.linkSeq() + ", elementIndex="
                    + output.elementIndex() + ", elementCount=" + output.elementCount());
        }
        byte[] payload = output.payload();
        byte[] frame = new byte[Integer.BYTES + payload.length];
        ByteBuffer.wrap(frame).order(ByteOrder.BIG_ENDIAN)
                .putInt(payload.length)
                .put(payload);
        return frame;
    }
}
