package com.exchange.history;

/**
 * 历史委托列表项（{@code order_history} 表一行）。
 *
 * @param orderId            委托 ID
 * @param userId             下单用户 ID
 * @param symbol             交易对名称（与 {@code history.symbols} 配置一致）
 * @param side               买卖方向（BUY / SELL）
 * @param status             终态（FILLED / CANCELED / REJECTED）
 * @param price              委托价（最小价格单位整数）
 * @param quantity           委托数量
 * @param filledQuantity     已成交数量
 * @param remainingQuantity  剩余数量
 * @param createdAtMicros    委托创建时间（微秒）
 * @param updatedAtMicros    进入终态时间（微秒）
 */
public record HistoryOrderItem(
        long orderId,
        long userId,
        String symbol,
        String side,
        String status,
        long price,
        long quantity,
        long filledQuantity,
        long remainingQuantity,
        long createdAtMicros,
        long updatedAtMicros) {
}
