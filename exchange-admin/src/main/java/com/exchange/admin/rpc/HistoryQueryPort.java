package com.exchange.admin.rpc;

import com.exchange.admin.web.AdminDtos.HistoryFundsFlowView;
import com.exchange.admin.web.AdminDtos.HistoryOrderView;
import com.exchange.admin.web.AdminDtos.HistoryTradeView;
import com.exchange.admin.web.AdminDtos.PageResponse;

/**
 * Admin -> history 服务的历史记录查询端口（QuestDB {@code order_history} /
 * {@code mf_trade} / {@code mf_funds_flow} 只读表）。
 *
 * <p>后台查询统一走 history 服务 HTTP 端口的 orders/trades/funds-flow 后台接口
 * （{@code userId} 可空表示全部用户），不直连 QuestDB。</p>
 */
public interface HistoryQueryPort {

    PageResponse<HistoryOrderView> orders(OrderCriteria criteria);

    PageResponse<HistoryTradeView> trades(TradeCriteria criteria);

    PageResponse<HistoryFundsFlowView> fundsFlow(FundsFlowCriteria criteria);

    /** 历史委托（{@code order_history}）查询条件。 */
    record OrderCriteria(
            Long userId,
            String symbol,
            String status,
            Long orderId,
            String from,
            String to,
            int page,
            int size) {
    }

    /** 撮合成交（{@code mf_trade}）查询条件。 */
    record TradeCriteria(
            Long userId,
            String symbol,
            Long orderId,
            Long tradeId,
            String from,
            String to,
            int page,
            int size) {
    }

    /** 账户资金流水（{@code mf_funds_flow}）查询条件。 */
    record FundsFlowCriteria(
            Long userId,
            String account,
            String op,
            Long orderId,
            Long tradeId,
            String from,
            String to,
            int page,
            int size) {
    }
}
