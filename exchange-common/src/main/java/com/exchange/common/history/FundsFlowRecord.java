package com.exchange.common.history;

/**
 * 账户资金流水记录：一次余额变动一行，由 Account Slot 通过 {@code account-funds-flow-aeron}
 * 批次发送到 history 模块，由 history 写入 QuestDB {@code mf_funds_flow}。
 *
 * <p>{@code eventId} 由 Account Slot 生产端生成并随消息固定编码，归档回放/重复投递时保持
 * 不变，与 {@code occurredAtMicros} 一起作为 QuestDB DEDUP 键 {@code (occurred_at, event_id)}。</p>
 */
public record FundsFlowRecord(
        long eventId,
        long userId,
        int accountId,
        byte op,
        long orderId,
        long tradeId,
        long amount,
        long availableAfter,
        long frozenAfter,
        long occurredAtMicros) {
}
