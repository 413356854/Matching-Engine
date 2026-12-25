package com.exchange.admin.web;

import com.exchange.admin.service.HistoryQueryService;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

/**
 * 后台历史记录列表查询（数据来自 QuestDB，经 history 服务只读接口访问）：
 *
 * <ul>
 *   <li>{@code GET /api/admin/history/orders}：历史委托（{@code order_history}）；</li>
 *   <li>{@code GET /api/admin/history/trades}：撮合成交（{@code mf_trade}）；</li>
 *   <li>{@code GET /api/admin/history/funds-flow}：账户流水（{@code mf_funds_flow}）。</li>
 * </ul>
 *
 * <p>三张表均分页返回 {@code {items, page, size, total}}；{@code userId} 可空表示全部用户，
 * {@code from}/{@code to} 支持 epoch 微秒或 ISO-8601（闭区间）。QuestDB / history 服务不可用时
 * 返回 503（reason=HISTORY_QUERY_UNAVAILABLE）。</p>
 */
@RestController
@RequestMapping("/api/admin/history")
public class AdminHistoryController {

    private final HistoryQueryService historyQueryService;

    public AdminHistoryController(HistoryQueryService historyQueryService) {
        this.historyQueryService = historyQueryService;
    }

    /**
     * 历史委托列表。
     *
     * @param userId  用户 ID（可空，全部用户）
     * @param symbol  交易对（可空，大小写与分隔符不敏感）
     * @param status  状态名逗号分隔（FILLED/CANCELED/REJECTED；ALL/空=不过滤）
     * @param orderId 委托 ID 精确过滤（可空）
     * @param from    创建时间起（可空；epoch 微秒或 ISO-8601）
     * @param to      创建时间止（可空；闭区间）
     */
    @GetMapping("/orders")
    public AdminDtos.PageResponse<AdminDtos.HistoryOrderView> orders(
            @RequestParam(required = false) Long userId,
            @RequestParam(required = false) String symbol,
            @RequestParam(required = false) String status,
            @RequestParam(required = false) Long orderId,
            @RequestParam(required = false) String from,
            @RequestParam(required = false) String to,
            @RequestParam(defaultValue = "0") int page,
            @RequestParam(defaultValue = "20") int size) {
        return historyQueryService.orders(
                userId, symbol, status, orderId, from, to, page, size);
    }

    /**
     * 撮合成交列表。
     *
     * @param userId  用户 ID（可空，全部成交；非空时经 order_history 归属吃单/挂单双方）
     * @param symbol  交易对（可空）
     * @param orderId 吃单或挂单委托 ID（可空）
     * @param tradeId 成交 ID（可空）
     * @param from    成交时间起（可空；按 executed_at 闭区间）
     * @param to      成交时间止（可空）
     */
    @GetMapping("/trades")
    public AdminDtos.PageResponse<AdminDtos.HistoryTradeView> trades(
            @RequestParam(required = false) Long userId,
            @RequestParam(required = false) String symbol,
            @RequestParam(required = false) Long orderId,
            @RequestParam(required = false) Long tradeId,
            @RequestParam(required = false) String from,
            @RequestParam(required = false) String to,
            @RequestParam(defaultValue = "0") int page,
            @RequestParam(defaultValue = "20") int size) {
        return historyQueryService.trades(
                userId, symbol, orderId, tradeId, from, to, page, size);
    }

    /**
     * 账户资金流水列表。
     *
     * @param userId  用户 ID（可空，全部用户）
     * @param account 币种账户名（BTC/USDT/ETH，可空；大小写不敏感）
     * @param op      流水类型逗号分隔（DEPOSIT/FREEZE/RELEASE/SETTLE；ALL/空=不过滤）
     * @param orderId 关联委托 ID（可空）
     * @param tradeId 关联成交 ID（可空）
     * @param from    流水时间起（可空；按 occurred_at 闭区间）
     * @param to      流水时间止（可空）
     */
    @GetMapping("/funds-flow")
    public AdminDtos.PageResponse<AdminDtos.HistoryFundsFlowView> fundsFlow(
            @RequestParam(required = false) Long userId,
            @RequestParam(required = false) String account,
            @RequestParam(required = false) String op,
            @RequestParam(required = false) Long orderId,
            @RequestParam(required = false) Long tradeId,
            @RequestParam(required = false) String from,
            @RequestParam(required = false) String to,
            @RequestParam(defaultValue = "0") int page,
            @RequestParam(defaultValue = "20") int size) {
        return historyQueryService.fundsFlow(
                userId, account, op, orderId, tradeId, from, to, page, size);
    }
}
