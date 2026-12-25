package com.exchange.history;

import java.util.List;

/** 历史委托分页结果：{@code items} 为当前页，{@code total} 为满足条件的总条数。 */
public record HistoryOrderPage(
        List<HistoryOrderItem> items, int page, int size, long total) {

    public HistoryOrderPage {
        items = items == null ? List.of() : List.copyOf(items);
    }
}
