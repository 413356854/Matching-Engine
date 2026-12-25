package com.exchange.wal;

import java.util.List;

/**
 * 批量 WAL 消息包装（基准测试专用）：一个 {@code BatchRecord} 固定包装 1,000 条已编码消息。
 *
 * <p>基准计时前先用 {@link #encode()} 把整批消息编码成一个 payload，再通过
 * {@link WalSlotRing#tryPublish(long, byte[])} 发布，用于对照“单条事件”路径；生产的分发路径
 * 使用 {@link WalSlotRing#tryPublishBatch(long, java.util.List)} 直接提交记录列表。
 * 批次组装和编码不计入 publish 耗时。</p>
 */
public record BatchRecord(List<byte[]> payloads) {

    public static final int DEFAULT_SIZE = 1_000;

    public BatchRecord {
        if (payloads == null || payloads.isEmpty()) {
            throw new IllegalArgumentException("payloads must not be empty");
        }
        payloads = List.copyOf(payloads);
    }

    /** 编码为单个 payload：每条消息为 4 字节长度前缀 + 消息字节。 */
    public byte[] encode() {
        int encodedBytes = 0;
        for (byte[] payload : payloads) {
            if (payload == null) {
                throw new IllegalArgumentException("payload must not be null");
            }
            encodedBytes += Integer.BYTES + payload.length;
        }
        byte[] encoded = new byte[encodedBytes];
        int offset = 0;
        for (byte[] payload : payloads) {
            int length = payload.length;
            encoded[offset++] = (byte) (length >>> 24);
            encoded[offset++] = (byte) (length >>> 16);
            encoded[offset++] = (byte) (length >>> 8);
            encoded[offset++] = (byte) length;
            System.arraycopy(payload, 0, encoded, offset, length);
            offset += length;
        }
        return encoded;
    }
}
