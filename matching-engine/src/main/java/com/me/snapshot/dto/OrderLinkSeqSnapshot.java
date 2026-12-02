package com.me.snapshot.dto;

/**
 * 委托模块的链路序列号水位，随快照一起持久化。
 *
 * <p>主序列号 {@code orderSeq} 仍在 {@link SnapshotPayload#orderSeq()}；这里只记录
 * 四条链路序号。恢复时必须先恢复这些水位，再允许新的 Aeron 发送 / Kafka 输出。
 */
public record OrderLinkSeqSnapshot(
        long sendFreezeSeq,
        long recvFreezeAckSeq,
        long sendSettleSeq,
        long recvSettleAckSeq) {
}
