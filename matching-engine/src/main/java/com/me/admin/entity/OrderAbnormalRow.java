package com.me.admin.entity;

import com.me.shared.order.OrderSide;
import com.me.shared.order.OrderType;
import java.time.Instant;

/**
 * QuestDB {@code ord_abnormal} 表的一行：Kafka 异步投递失败的下单命令。
 *
 * <p>不做去重；同一 orderId 可能因为重复回调出现多行。
 */
public record OrderAbnormalRow(
        long orderId,
        String requestId,
        long userId,
        String symbol,
        OrderSide side,
        OrderType type,
        long price,
        long quantity,
        long amount,
        int priceScale,
        int baseRawScale,
        int quoteRawScale,
        String error,
        Instant failedAt) {
}
