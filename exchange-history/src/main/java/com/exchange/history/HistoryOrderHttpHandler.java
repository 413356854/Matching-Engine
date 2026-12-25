package com.exchange.history;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpHandler;
import java.io.IOException;
import java.util.List;
import java.util.Map;

/**
 * 历史委托查询 HTTP 接口（history 服务自带 HTTP 端口，默认 9106）：
 *
 * <ul>
 *   <li>{@code GET /api/history/orders/user}：前端用户查询本人历史委托，{@code userId} 必填且 &gt; 0；</li>
 *   <li>{@code GET /api/history/orders/admin}：后台查询历史委托，{@code userId} 可空（空/0 表示全部用户）。</li>
 * </ul>
 *
 * <p>通用查询参数：{@code symbol}（交易对，支持 {@code BTCUSDT}/{@code BTC-USDT}/
 * {@code btc/usdt}，大小写与分隔符不敏感）、{@code status}（{@code FILLED}/{@code CANCELED}/
 * {@code REJECTED}，逗号分隔；{@code ALL} 或空表示不过滤）、{@code orderId}（可选精确匹配）、
 * {@code from}/{@code to}（按委托创建时间 {@code created_at} 过滤，闭区间；支持 epoch 微秒或
 * ISO-8601 时间字符串如 {@code 2026-12-20T00:00:00Z}）、{@code page}（默认 0）、
 * {@code size}（默认 20，范围 1..200）。</p>
 *
 * <p>响应：成功 200 返回 {@code {"items":[...],"page":0,"size":20,"total":N}}；
 * 参数非法 400、非 GET 405、QuestDB 不可用 503，错误体为
 * {@code {"status":400,"error":"Bad Request","message":"..."}}。</p>
 */
public final class HistoryOrderHttpHandler implements HttpHandler {

    private final HistoryOrderQueryPort queryPort;
    private final HistoryOrderQuery.Scope scope;

    public HistoryOrderHttpHandler(
            HistoryOrderQueryPort queryPort, HistoryOrderQuery.Scope scope) {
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
            HistoryOrderQuery query = parseQuery(params, scope);
            HistoryOrderPage page = queryPort.query(query);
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

    static Map<String, String> parseQueryString(String rawQuery) {
        return HistoryHttpSupport.parseQueryString(rawQuery);
    }

    static HistoryOrderQuery parseQuery(
            Map<String, String> params, HistoryOrderQuery.Scope scope) {
        Map<String, String> values = params == null ? Map.of() : params;
        long userId = HistoryHttpSupport.optionalLong(values, "userId", 0L);
        Long orderId = HistoryHttpSupport.optionalNullableLong(values, "orderId");
        String symbol = values.get("symbol");
        String rawStatus = values.get("status");
        List<String> statuses = rawStatus == null || rawStatus.isBlank()
                ? List.of() : List.of(rawStatus);
        Long fromMicros = HistoryHttpSupport.parseTimestampMicros(values.get("from"), "from");
        Long toMicros = HistoryHttpSupport.parseTimestampMicros(values.get("to"), "to");
        int page = HistoryHttpSupport.optionalInt(values, "page", 0);
        int size = HistoryHttpSupport.optionalInt(
                values, "size", HistoryOrderQuery.DEFAULT_PAGE_SIZE);
        return new HistoryOrderQuery(
                scope, userId, orderId, symbol, statuses, fromMicros, toMicros, page, size);
    }

    static Long parseTimestampMicros(String raw, String name) {
        return HistoryHttpSupport.parseTimestampMicros(raw, name);
    }

    static String toJson(HistoryOrderPage page) {
        StringBuilder out = new StringBuilder(256);
        out.append("{\"items\":[");
        for (int i = 0; i < page.items().size(); i++) {
            if (i > 0) {
                out.append(',');
            }
            HistoryOrderItem item = page.items().get(i);
            out.append("{\"orderId\":").append(item.orderId())
                    .append(",\"userId\":").append(item.userId())
                    .append(",\"symbol\":\"")
                    .append(HistoryHttpSupport.escapeJson(item.symbol())).append('"')
                    .append(",\"side\":\"")
                    .append(HistoryHttpSupport.escapeJson(item.side())).append('"')
                    .append(",\"status\":\"")
                    .append(HistoryHttpSupport.escapeJson(item.status())).append('"')
                    .append(",\"price\":").append(item.price())
                    .append(",\"quantity\":").append(item.quantity())
                    .append(",\"filledQuantity\":").append(item.filledQuantity())
                    .append(",\"remainingQuantity\":").append(item.remainingQuantity())
                    .append(",\"createdAtMicros\":").append(item.createdAtMicros())
                    .append(",\"updatedAtMicros\":").append(item.updatedAtMicros())
                    .append('}');
        }
        out.append("],\"page\":").append(page.page())
                .append(",\"size\":").append(page.size())
                .append(",\"total\":").append(page.total())
                .append('}');
        return out.toString();
    }

    static String errorJson(int status, String error, String message) {
        return HistoryHttpSupport.errorJson(status, error, message);
    }

    static String escapeJson(String value) {
        return HistoryHttpSupport.escapeJson(value);
    }
}
