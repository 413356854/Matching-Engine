package com.exchange.history;

import java.util.List;

/** 成交记录分页结果：{@code items} 为当前页，{@code total} 为满足条件的总条数。 */
public record HistoryTradePage(
        List<HistoryTradeItem> items, int page, int size, long total) {

    public HistoryTradePage {
        items = items == null ? List.of() : List.copyOf(items);
    }
}
