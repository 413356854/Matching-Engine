package com.exchange.history;

/**
 * 账户资金流水列表项（{@code mf_funds_flow} 表一行）。
 *
 * @param eventId           资金流水事件 ID（与 occurredAtMicros 组成幂等键）
 * @param userId            用户 ID
 * @param account           币种账户名（BTC / USDT / ETH）
 * @param op                变动类型（DEPOSIT / FREEZE / RELEASE / SETTLE）
 * @param orderId           关联委托 ID（充值/非委托场景为 0）
 * @param tradeId           关联成交 ID（非成交场景为 0）
 * @param amount            变动金额
 * @param availableAfter    变动后可用余额
 * @param frozenAfter       变动后冻结余额
 * @param occurredAtMicros  流水发生时间（微秒）
 */
public record HistoryFundsFlowItem(
        long eventId,
        long userId,
        String account,
        String op,
        long orderId,
        long tradeId,
        long amount,
        long availableAfter,
        long frozenAfter,
        long occurredAtMicros) {
}
