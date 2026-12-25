package com.exchange.history;

/** 历史委托查询端口（HTTP 接口层与 QuestDB 查询实现之间的抽象，便于单测替换）。 */
@FunctionalInterface
public interface HistoryOrderQueryPort {

    HistoryOrderPage query(HistoryOrderQuery query);
}
