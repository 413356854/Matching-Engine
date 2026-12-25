package com.exchange.common.api;

import java.util.List;

/**
 * 当前委托列表查询结果。
 *
 * @param orders 当前页委托列表（按 orderId 倒序）
 * @param total  满足过滤条件的委托总数
 */
public record OrderQueryResult(List<OrderSummary> orders, int total) {

    public OrderQueryResult {
        orders = List.copyOf(orders == null ? List.of() : orders);
    }

    public static OrderQueryResult empty() {
        return new OrderQueryResult(List.of(), 0);
    }
}
