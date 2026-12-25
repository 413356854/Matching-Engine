package com.exchange.common.api;

/**
 * 当前（非终态）委托列表中的一条委托。
 *
 * <p>字段在查询时直接从 Order Slot 的实时状态读取，接受并发下的旧值/字段不一致
 * （实时查询语义），不做跨线程快照一致性加固。</p>
 */
public record OrderSummary(
        long orderId,
        long userId,
        int symbolId,
        byte side,
        long price,
        long quantity,
        long filledQuantity,
        long remainingQuantity,
        byte status,
        long createdAtMicros) {
}
