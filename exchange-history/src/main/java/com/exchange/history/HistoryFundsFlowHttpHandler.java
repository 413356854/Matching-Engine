package com.exchange.history;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpHandler;
import java.io.IOException;
import java.util.List;
import java.util.Map;

/**
 * 账户资金流水查询 HTTP 接口（history 服务自带 HTTP 端口，默认 9106）：
 *
 * <ul>
 *   <li>{@code GET /api/history/funds-flow/user}：前端用户查询本人账户流水，{@code userId} 必填且 &gt; 0；</li>
 *   <li>{@code GET /api/history/funds-flow/admin}：后台查询账户流水，{@code userId} 可空（空/0 表示全部用户）。</li>
 * </ul>
 *
 * <p>通用查询参数：{@code account}（币种账户名，如 BTC/USDT/ETH，大小写不敏感）、
 * {@code op}（DEPOSIT/FREEZE/RELEASE/SETTLE，逗号分隔；{@code ALL} 或空表示不过滤）、
 * {@code orderId}/{@code tradeId}（可选精确匹配）、{@code from}/{@code to}（按流水时间
 * {@code occurred_at} 过滤，闭区间；支持 epoch 微秒或 ISO-8601）、{@code page}（默认 0）、
 * {@code size}（默认 20，范围 1..200）。</p>
 *
 * <p>响应：成功 200 返回 {@code {"items":[...],"page":0,"size":20,"total":N}}；
 * 参数非法 400、非 GET 405、QuestDB 不可用 503。</p>
 */
public final class HistoryFundsFlowHttpHandler implements HttpHandler {

    private final HistoryFundsFlowQueryPort queryPort;
    private final HistoryFundsFlowQuery.Scope scope;

    public HistoryFundsFlowHttpHandler(
            HistoryFundsFlowQueryPort queryPort, HistoryFundsFlowQuery.Scope scope) {
        if (queryPort == null) {
            throw new IllegalArgumentException("queryPort must not be null");
        }
        if (scope == null) {
            throw new IllegalArgumentException("scope must not be null");
        }
        this.queryPort = queryPort;
        this.scope = scope;
    }

    @Override
    public void handle(HttpExchange exchange) throws IOException {
        try {
            if (!"GET".equalsIgnoreCase(exchange.getRequestMethod())) {
                exchange.getResponseHeaders().set("Allow", "GET");
                HistoryHttpSupport.writeJson(exchange, 405,
                        HistoryHttpSupport.errorJson(
                                405, "Method Not Allowed", "only GET is supported"));
                return;
            }
            Map<String, String> params = HistoryHttpSupport.parseQueryString(
                    exchange.getRequestURI().getRawQuery());
            HistoryFundsFlowQuery query = parseQuery(params, scope);
            HistoryFundsFlowPage page = queryPort.query(query);
            HistoryHttpSupport.writeJson(exchange, 200, toJson(page));
        } catch (IllegalArgumentException e) {
            HistoryHttpSupport.writeJson(exchange, 400,
                    HistoryHttpSupport.errorJson(400, "Bad Request", e.getMessage()));
        } catch (QuestDbException e) {
            HistoryHttpSupport.writeJson(exchange, 503,
                    HistoryHttpSupport.errorJson(503, "Service Unavailable", e.getMessage()));
        } catch (RuntimeException e) {
            String message = e.getMessage() == null
                    ? e.getClass().getSimpleName() : e.getMessage();
            HistoryHttpSupport.writeJson(exchange, 500,
                    HistoryHttpSupport.errorJson(500, "Internal Server Error", message));
        } finally {
            exchange.close();
        }
    }

    static HistoryFundsFlowQuery parseQuery(
            Map<String, String> params, HistoryFundsFlowQuery.Scope scope) {
        Map<String, String> values = params == null ? Map.of() : params;
        long userId = HistoryHttpSupport.optionalLong(values, "userId", 0L);
        String account = values.get("account");
        String rawOp = values.get("op");
        List<String> ops = rawOp == null || rawOp.isBlank()
                ? List.of() : List.of(rawOp);
        Long orderId = HistoryHttpSupport.optionalNullableLong(values, "orderId");
        Long tradeId = HistoryHttpSupport.optionalNullableLong(values, "tradeId");
        Long fromMicros = HistoryHttpSupport.parseTimestampMicros(values.get("from"), "from");
        Long toMicros = HistoryHttpSupport.parseTimestampMicros(values.get("to"), "to");
        int page = HistoryHttpSupport.optionalInt(values, "page", 0);
        int size = HistoryHttpSupport.optionalInt(
                values, "size", HistoryFundsFlowQuery.DEFAULT_PAGE_SIZE);
        return new HistoryFundsFlowQuery(
                scope, userId, account, ops, orderId, tradeId, fromMicros, toMicros, page, size);
    }

    static String toJson(HistoryFundsFlowPage page) {
        StringBuilder out = new StringBuilder(320);
        out.append("{\"items\":[");
        for (int i = 0; i < page.items().size(); i++) {
            if (i > 0) {
                out.append(',');
            }
            HistoryFundsFlowItem item = page.items().get(i);
            out.append("{\"eventId\":").append(item.eventId())
                    .append(",\"userId\":").append(item.userId())
                    .append(",\"account\":\"")
                    .append(HistoryHttpSupport.escapeJson(item.account())).append('"')
                    .append(",\"op\":\"")
                    .append(HistoryHttpSupport.escapeJson(item.op())).append('"')
                    .append(",\"orderId\":").append(item.orderId())
                    .append(",\"tradeId\":").append(item.tradeId())
                    .append(",\"amount\":").append(item.amount())
                    .append(",\"availableAfter\":").append(item.availableAfter())
                    .append(",\"frozenAfter\":").append(item.frozenAfter())
                    .append(",\"occurredAtMicros\":").append(item.occurredAtMicros())
                    .append('}');
        }
        out.append("],\"page\":").append(page.page())
                .append(",\"size\":").append(page.size())
                .append(",\"total\":").append(page.total())
                .append('}');
        return out.toString();
    }
}
