package com.exchange.history;

/** 账户资金流水查询端口（HTTP 接口层与 QuestDB 查询实现之间的抽象，便于单测替换）。 */
@FunctionalInterface
public interface HistoryFundsFlowQueryPort {

    HistoryFundsFlowPage query(HistoryFundsFlowQuery query);
}
