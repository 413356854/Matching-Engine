package com.me.admin.vo;

import java.util.List;

/**
 * 管理端异常订单查询结果。
 *
 * <p>成功时 {@code orders} 按失败时间倒序（最新在前）；失败时 {@code reason} 是错误码。
 */
public record AdminAbnormalOrderQueryView(
        boolean success,
        String reason,
        Long userId,
        String symbol,
        List<AdminAbnormalOrderView> orders) {

    public AdminAbnormalOrderQueryView {
        orders = orders == null ? List.of() : List.copyOf(orders);
    }

    public static AdminAbnormalOrderQueryView success(Long userId, String symbol,
                                                      List<AdminAbnormalOrderView> orders) {
        return new AdminAbnormalOrderQueryView(true, null, userId, symbol, orders);
    }

    public static AdminAbnormalOrderQueryView rejected(Long userId, String symbol,
                                                       String reason) {
        return new AdminAbnormalOrderQueryView(false, reason, userId, symbol, List.of());
    }
}
