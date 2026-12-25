package com.exchange.history;

/**
 * 成交记录列表项（{@code mf_trade} 表一行）。
 *
 * @param tradeId          成交 ID
 * @param symbol           交易对名称
 * @param takerSide        吃单方方向（BUY / SELL）
 * @param price            成交价
 * @param quantity         成交数量
 * @param amount           成交金额（price × quantity）
 * @param takerOrderId     吃单委托 ID
 * @param makerOrderId     挂单委托 ID
 * @param executedAtMicros 成交时间（微秒）
 * @param role             用户角色（TAKER / MAKER）；未按用户过滤（后台查全部）时为 null
 * @param userSide         用户方向（BUY / SELL）；未按用户过滤时为 null
 * @param userOrderId      用户自己的委托 ID；未按用户过滤时为 null
 */
public record HistoryTradeItem(
        long tradeId,
        String symbol,
        String takerSide,
        long price,
        long quantity,
        long amount,
        long takerOrderId,
        long makerOrderId,
        long executedAtMicros,
        String role,
        String userSide,
        Long userOrderId) {
}
