package com.exchange.admin.service;

import com.exchange.admin.rpc.HistoryQueryPort;
import com.exchange.admin.rpc.HistoryQueryPort.FundsFlowCriteria;
import com.exchange.admin.rpc.HistoryQueryPort.OrderCriteria;
import com.exchange.admin.rpc.HistoryQueryPort.TradeCriteria;
import com.exchange.admin.web.AdminDtos;
import org.springframework.stereotype.Service;

/**
 * 后台历史记录查询服务：历史委托（QuestDB {@code order_history}）、撮合成交
 * （{@code mf_trade}）与账户流水（{@code mf_funds_flow}）。
 *
 * <p>参数校验规则与 history 服务后台接口一致，分页/数字 ID 在 admin 侧提前校验，
 * 时间范围（{@code from}/{@code to}）与枚举值（{@code status}/{@code op}）由 history
 * 服务统一校验并查询 QuestDB。</p>
 */
@Service
public class HistoryQueryService {

    private final HistoryQueryPort historyQueryPort;

    public HistoryQueryService(HistoryQueryPort historyQueryPort) {
        this.historyQueryPort = historyQueryPort;
    }

    public AdminDtos.PageResponse<AdminDtos.HistoryOrderView> orders(
            Long userId, String symbol, String status, Long orderId,
            String from, String to, int page, int size) {
        validateCommon(userId, orderId, page, size);
        return historyQueryPort.orders(new OrderCriteria(
                userId, trimToNull(symbol), trimToNull(status), orderId,
                trimToNull(from), trimToNull(to), page, size));
    }

    public AdminDtos.PageResponse<AdminDtos.HistoryTradeView> trades(
            Long userId, String symbol, Long orderId, Long tradeId,
            String from, String to, int page, int size) {
        validateCommon(userId, orderId, page, size);
        validatePositiveId(tradeId, "tradeId");
        return historyQueryPort.trades(new TradeCriteria(
                userId, trimToNull(symbol), orderId, tradeId,
                trimToNull(from), trimToNull(to), page, size));
    }

    public AdminDtos.PageResponse<AdminDtos.HistoryFundsFlowView> fundsFlow(
            Long userId, String account, String op, Long orderId, Long tradeId,
            String from, String to, int page, int size) {
        validateCommon(userId, orderId, page, size);
        validatePositiveId(tradeId, "tradeId");
        return historyQueryPort.fundsFlow(new FundsFlowCriteria(
                userId, trimToNull(account), trimToNull(op), orderId, tradeId,
                trimToNull(from), trimToNull(to), page, size));
    }

    private static void validateCommon(Long userId, Long orderId, int page, int size) {
        AdminUserService.validatePage(page, size);
        if (userId != null && userId < 0L) {
            throw new IllegalArgumentException("userId must be >= 0");
        }
        validatePositiveId(orderId, "orderId");
    }

    private static void validatePositiveId(Long value, String name) {
        if (value != null && value < 1L) {
            throw new IllegalArgumentException(name + " must be >= 1");
        }
    }

    private static String trimToNull(String value) {
        if (value == null) {
            return null;
        }
        String trimmed = value.trim();
        return trimmed.isEmpty() ? null : trimmed;
    }
}
