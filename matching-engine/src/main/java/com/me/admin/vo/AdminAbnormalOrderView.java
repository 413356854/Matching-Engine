package com.me.admin.vo;

import com.me.admin.entity.OrderAbnormalRow;
import java.time.Instant;

/**
 * 管理端异常订单视图：一条 Kafka 异步投递失败的下单命令。
 *
 * <p>价格、数量、金额均为对应精度的最小单位整数；{@code failedAt} 是 producer 回调
 * 报告失败的时间。同一 orderId 可能因重复回调出现多条记录（表不去重）。
 */
public record AdminAbnormalOrderView(
        long orderId,
        String requestId,
        long userId,
        String symbol,
        String side,
        String type,
        long price,
        long quantity,
        long amount,
        int priceScale,
        int baseRawScale,
        int quoteRawScale,
        String error,
        Instant failedAt) {

    public static AdminAbnormalOrderView from(OrderAbnormalRow row) {
        return new AdminAbnormalOrderView(
                row.orderId(),
                row.requestId(),
                row.userId(),
                row.symbol(),
                row.side() == null ? null : row.side().name(),
                row.type() == null ? null : row.type().name(),
                row.price(),
                row.quantity(),
                row.amount(),
                row.priceScale(),
                row.baseRawScale(),
                row.quoteRawScale(),
                row.error(),
                row.failedAt());
    }
}
