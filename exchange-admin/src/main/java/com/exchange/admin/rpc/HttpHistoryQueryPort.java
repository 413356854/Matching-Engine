package com.exchange.admin.rpc;

import com.exchange.admin.web.AdminDtos.HistoryFundsFlowView;
import com.exchange.admin.web.AdminDtos.HistoryOrderView;
import com.exchange.admin.web.AdminDtos.HistoryTradeView;
import com.exchange.admin.web.AdminDtos.PageResponse;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;
import tools.jackson.databind.DeserializationFeature;
import tools.jackson.databind.json.JsonMapper;

/**
 * 通过 history 服务 HTTP 只读接口查询 QuestDB 历史表的实现。
 *
 * <p>调用 history 服务（默认 {@code http://127.0.0.1:9106}）的后台查询接口：</p>
 * <ul>
 *   <li>{@code GET /api/history/orders/admin} → QuestDB {@code order_history}；</li>
 *   <li>{@code GET /api/history/trades/admin} → QuestDB {@code mf_trade}；</li>
 *   <li>{@code GET /api/history/funds-flow/admin} → QuestDB {@code mf_funds_flow}。</li>
 * </ul>
 *
 * <p>history 返回 400 时把错误信息透传为 {@link IllegalArgumentException}（REST 层 400）；
 * 连接失败、超时、关闭、503 或响应无法解析时抛出
 * {@link HistoryQueryUnavailableException}（REST 层 503）。连接超时/读取超时受
 * {@code exchange.admin.history.timeout-ms} 控制。</p>
 */
@Component
public class HttpHistoryQueryPort implements HistoryQueryPort {

    private static final JsonMapper MAPPER = JsonMapper.builder()
            .disable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES)
            .build();

    private final boolean enabled;
    private final String historyUrl;
    private final long timeoutMillis;
    private final HttpClient http;

    @Autowired
    public HttpHistoryQueryPort(
            @Value("${exchange.admin.history.enabled:true}") boolean enabled,
            @Value("${exchange.admin.history.history-url:http://127.0.0.1:9106}")
                    String historyUrl,
            @Value("${exchange.admin.history.timeout-ms:3000}") long timeoutMillis) {
        this.enabled = enabled;
        this.historyUrl = normalizeBase(historyUrl);
        this.timeoutMillis = Math.max(1L, timeoutMillis);
        this.http = HttpClient.newBuilder()
                .connectTimeout(Duration.ofMillis(this.timeoutMillis))
                // history 服务 HTTP 在本机回环，显式直连，避免全局系统代理设置影响
                .proxy(HttpClient.Builder.NO_PROXY)
                .build();
    }

    @Override
    public PageResponse<HistoryOrderView> orders(OrderCriteria criteria) {
        requireCriteria(criteria);
        Map<String, String> params = new LinkedHashMap<>();
        putIfPresent(params, "userId", criteria.userId());
        putIfPresent(params, "symbol", criteria.symbol());
        putIfPresent(params, "status", criteria.status());
        putIfPresent(params, "orderId", criteria.orderId());
        putIfPresent(params, "from", criteria.from());
        putIfPresent(params, "to", criteria.to());
        params.put("page", Integer.toString(criteria.page()));
        params.put("size", Integer.toString(criteria.size()));
        OrderPage page = get("/api/history/orders/admin", params, OrderPage.class);
        return toPage(page.items(), page.page(), page.size(), page.total());
    }

    @Override
    public PageResponse<HistoryTradeView> trades(TradeCriteria criteria) {
        requireCriteria(criteria);
        Map<String, String> params = new LinkedHashMap<>();
        putIfPresent(params, "userId", criteria.userId());
        putIfPresent(params, "symbol", criteria.symbol());
        putIfPresent(params, "orderId", criteria.orderId());
        putIfPresent(params, "tradeId", criteria.tradeId());
        putIfPresent(params, "from", criteria.from());
        putIfPresent(params, "to", criteria.to());
        params.put("page", Integer.toString(criteria.page()));
        params.put("size", Integer.toString(criteria.size()));
        TradePage page = get("/api/history/trades/admin", params, TradePage.class);
        return toPage(page.items(), page.page(), page.size(), page.total());
    }

    @Override
    public PageResponse<HistoryFundsFlowView> fundsFlow(FundsFlowCriteria criteria) {
        requireCriteria(criteria);
        Map<String, String> params = new LinkedHashMap<>();
        putIfPresent(params, "userId", criteria.userId());
        putIfPresent(params, "account", criteria.account());
        putIfPresent(params, "op", criteria.op());
        putIfPresent(params, "orderId", criteria.orderId());
        putIfPresent(params, "tradeId", criteria.tradeId());
        putIfPresent(params, "from", criteria.from());
        putIfPresent(params, "to", criteria.to());
        params.put("page", Integer.toString(criteria.page()));
        params.put("size", Integer.toString(criteria.size()));
        FundsFlowPage page = get("/api/history/funds-flow/admin", params, FundsFlowPage.class);
        return toPage(page.items(), page.page(), page.size(), page.total());
    }

    private <T> T get(String path, Map<String, String> params, Class<T> type) {
        if (!enabled) {
            throw new HistoryQueryUnavailableException(
                    "历史查询已关闭（exchange.admin.history.enabled=false）");
        }
        String query = encodeParams(params);
        String url = historyUrl + path + (query.isEmpty() ? "" : "?" + query);
        try {
            HttpRequest request = HttpRequest.newBuilder(URI.create(url))
                    .timeout(Duration.ofMillis(timeoutMillis))
                    .header("Accept", "application/json")
                    .GET()
                    .build();
            HttpResponse<String> response = http.send(
                    request, HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
            String body = response.body() == null ? "" : response.body();
            int status = response.statusCode();
            if (status / 100 != 2) {
                String message = errorMessage(body);
                if (status == 400) {
                    throw new IllegalArgumentException(message == null || message.isBlank()
                            ? "历史查询参数非法" : message);
                }
                throw new HistoryQueryUnavailableException(
                        "历史查询服务返回 HTTP " + status
                                + (message == null || message.isBlank() ? "" : "：" + message));
            }
            try {
                T result = MAPPER.readValue(body, type);
                if (result == null) {
                    throw new HistoryQueryUnavailableException("历史查询服务响应为空");
                }
                return result;
            } catch (HistoryQueryUnavailableException e) {
                throw e;
            } catch (RuntimeException e) {
                throw new HistoryQueryUnavailableException(
                        "历史查询服务响应解析失败：" + e.getMessage(), e);
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new HistoryQueryUnavailableException("历史查询被中断", e);
        } catch (HistoryQueryUnavailableException | IllegalArgumentException e) {
            throw e;
        } catch (Exception e) {
            String message = e.getMessage() == null ? e.getClass().getSimpleName() : e.getMessage();
            throw new HistoryQueryUnavailableException(
                    "历史查询服务不可达（" + historyUrl + "）：" + message, e);
        }
    }

    private static <T> PageResponse<T> toPage(
            List<T> items, int page, int size, long total) {
        return new PageResponse<>(items == null ? List.of() : items, page, size, total);
    }

    private static void requireCriteria(Object criteria) {
        if (criteria == null) {
            throw new IllegalArgumentException("criteria must not be null");
        }
    }

    private static void putIfPresent(Map<String, String> params, String name, Object value) {
        if (value == null) {
            return;
        }
        String text = value.toString().trim();
        if (!text.isEmpty()) {
            params.put(name, text);
        }
    }

    private static String encodeParams(Map<String, String> params) {
        StringBuilder out = new StringBuilder();
        for (Map.Entry<String, String> entry : params.entrySet()) {
            if (out.length() > 0) {
                out.append('&');
            }
            out.append(URLEncoder.encode(entry.getKey(), StandardCharsets.UTF_8))
                    .append('=')
                    .append(URLEncoder.encode(entry.getValue(), StandardCharsets.UTF_8));
        }
        return out.toString();
    }

    private static String errorMessage(String body) {
        if (body == null || body.isBlank()) {
            return null;
        }
        try {
            ErrorBody error = MAPPER.readValue(body, ErrorBody.class);
            if (error.message() != null && !error.message().isBlank()) {
                return error.message();
            }
            return error.error();
        } catch (RuntimeException e) {
            String compact = body.replaceAll("\\s+", " ").trim();
            return compact.length() > 160 ? compact.substring(0, 160) + "…" : compact;
        }
    }

    private static String normalizeBase(String raw) {
        String base = raw == null ? "" : raw.trim();
        while (base.endsWith("/")) {
            base = base.substring(0, base.length() - 1);
        }
        return base;
    }

    private record OrderPage(List<HistoryOrderView> items, int page, int size, long total) {
    }

    private record TradePage(List<HistoryTradeView> items, int page, int size, long total) {
    }

    private record FundsFlowPage(
            List<HistoryFundsFlowView> items, int page, int size, long total) {
    }

    private record ErrorBody(int status, String error, String message) {
    }
}
