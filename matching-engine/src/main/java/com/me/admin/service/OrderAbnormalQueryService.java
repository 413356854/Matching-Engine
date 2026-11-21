package com.me.admin.service;

import com.me.admin.entity.OrderAbnormalRow;
import java.util.List;

/**
 * 管理端异常订单查询：按用户 / 交易对筛选，按失败时间倒序。
 */
public interface OrderAbnormalQueryService {

    /**
     * @param userId 用户 ID；{@code null} 表示不筛选
     * @param symbol 交易对（大写）；{@code null} 表示不筛选
     * @param limit  1..1000，超出范围由实现夹取
     */
    List<OrderAbnormalRow> list(Long userId, String symbol, int limit);
}
