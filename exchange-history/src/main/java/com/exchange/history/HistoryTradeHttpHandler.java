package com.exchange.history;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpHandler;
import java.io.IOException;
import java.util.Map;

/**
 * 成交记录查询 HTTP 接口（history 服务自带 HTTP 端口，默认 9106）：
 *
 * <ul>
 *   <li>{@code GET /api/history/trades/user}：前端用户查询本人成交记录，{@code userId} 必填且 &gt; 0；</li>
 *   <li>{@code GET /api/history/trades/admin}：后台查询成交记录，{@code userId} 可空（空/0 表示全部成交）。</li>
 * </ul>
 *
 * <p>通用查询参数：{@code symbol}（交易对，支持 {@code BTCUSDT}/{@code BTC-USDT}/
 * {@code btc/usdt}）、{@code orderId}（吃单或挂单委托 ID 精确匹配）、{@code tradeId}
 * （成交 ID 精确匹配）、{@code from}/{@code to}（按成交时间 {@code executed_at} 过滤，
 * 闭区间；支持 epoch 微秒或 ISO-8601）、{@code page}（默认 0）、{@code size}
 * （默认 20，范围 1..200）。</p>
 *
 * <p>响应：成功 200 返回 {@code {"items":[...],"page":0,"size":20,"total":N}}；按用户过滤
 * （user 接口或 admin 带 userId）时每个列表项额外带 {@code role}（TAKER/MAKER）、
 * {@code userSide}（该用户方向）与 {@code userOrderId}，否则这三项为 {@code null}。
 * 参数非法 400、非 GET 405、QuestDB 不可用 503。</p>
 */
public final class HistoryTradeHttpHandler implements HttpHandler {

    private final HistoryTradeQueryPort queryPort;
    private final HistoryTradeQuery.Scope scope;

    public HistoryTradeHttpHandler(
            HistoryTradeQueryPort queryPort, HistoryTradeQuery.Scope scope) {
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
            HistoryTradeQuery query = parseQuery(params, scope);
            HistoryTradePage page = queryPort.query(query);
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

    static HistoryTradeQuery parseQuery(
            Map<String, String> params, HistoryTradeQuery.Scope scope) {
        Map<String, String> values = params == null ? Map.of() : params;
        long userId = HistoryHttpSupport.optionalLong(values, "userId", 0L);
        Long tradeId = HistoryHttpSupport.optionalNullableLong(values, "tradeId");
        Long orderId = HistoryHttpSupport.optionalNullableLong(values, "orderId");
        String symbol = values.get("symbol");
        Long fromMicros = HistoryHttpSupport.parseTimestampMicros(values.get("from"), "from");
        Long toMicros = HistoryHttpSupport.parseTimestampMicros(values.get("to"), "to");
        int page = HistoryHttpSupport.optionalInt(values, "page", 0);
        int size = HistoryHttpSupport.optionalInt(
                values, "size", HistoryTradeQuery.DEFAULT_PAGE_SIZE);
        return new HistoryTradeQuery(
                scope, userId, tradeId, orderId, symbol, fromMicros, toMicros, page, size);
    }

    static String toJson(HistoryTradePage page) {
        StringBuilder out = new StringBuilder(320);
        out.append("{\"items\":[");
        for (int i = 0; i < page.items().size(); i++) {
            if (i > 0) {
                out.append(',');
            }
            HistoryTradeItem item = page.items().get(i);
            out.append("{\"tradeId\":").append(item.tradeId())
                    .append(",\"symbol\":\"")
                    .append(HistoryHttpSupport.escapeJson(item.symbol())).append('"')
                    .append(",\"takerSide\":\"")
                    .append(HistoryHttpSupport.escapeJson(item.takerSide())).append('"')
                    .append(",\"price\":").append(item.price())
                    .append(",\"quantity\":").append(item.quantity())
                    .append(",\"amount\":").append(item.amount())
                    .append(",\"takerOrderId\":").append(item.takerOrderId())
                    .append(",\"makerOrderId\":").append(item.makerOrderId())
                    .append(",\"executedAtMicros\":").append(item.executedAtMicros())
                    .append(",\"role\":");
            appendNullableString(out, item.role());
            out.append(",\"userSide\":");
            appendNullableString(out, item.userSide());
            out.append(",\"userOrderId\":");
            if (item.userOrderId() == null) {
                out.append("null");
            } else {
                out.append(item.userOrderId());
            }
            out.append('}');
        }
        out.append("],\"page\":").append(page.page())
                .append(",\"size\":").append(page.size())
                .append(",\"total\":").append(page.total())
                .append('}');
        return out.toString();
    }

    private static void appendNullableString(StringBuilder out, String value) {
        if (value == null) {
            out.append("null");
        } else {
            out.append('"').append(HistoryHttpSupport.escapeJson(value)).append('"');
        }
    }
}
