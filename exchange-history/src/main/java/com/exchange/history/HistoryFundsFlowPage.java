package com.exchange.history;

import java.util.List;

/** 账户资金流水分页结果：{@code items} 为当前页，{@code total} 为满足条件的总条数。 */
public record HistoryFundsFlowPage(
        List<HistoryFundsFlowItem> items, int page, int size, long total) {

    public HistoryFundsFlowPage {
        items = items == null ? List.of() : List.copyOf(items);
    }
}
