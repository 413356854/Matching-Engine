package com.me.snapshot.dto;

/**
 * 账户模块的序列号水位，随快照一起持久化。
 *
 * <p>主序列号 {@code accountSeq} 仍在 {@link SnapshotPayload#accountSeq()}；这里记录
 * 资金流水号 {@code flowId} 与六条链路序号。账户不再依赖 Kafka offset 恢复，这些序号
 * 是 Aeron 链路恢复的切点。
 */
public record AccountLinkSeqSnapshot(
        long flowId,
        long recvDepositSeq,
        long sendDepositResultSeq,
        long recvFreezeSeq,
        long sendFreezeAckSeq,
        long recvSettleSeq,
        long sendSettleAckSeq) {
}
