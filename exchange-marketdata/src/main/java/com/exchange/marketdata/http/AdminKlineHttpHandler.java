package com.exchange.marketdata.http;

import com.exchange.common.kline.Kline;
import com.exchange.common.kline.KlineInterval;
import com.exchange.common.kline.KlineStoreException;
import com.exchange.marketdata.kline.KlineService;
import com.exchange.marketdata.kline.SymbolNames;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpHandler;
import java.io.IOException;
import java.util.List;
import java.util.Locale;
import java.util.Map;

/**
 * 管理端 K 线接口（挂载在 marketdata 服务 HTTP 端口 9107，替代源实现的 Spring
 * {@code AdminKlineController}）。
 *
 * <p>{@code GET /api/admin/klines} 查询归档的 K 线，按 bucket 起点倒序。筛选参数均可选：
 * {@code symbol}、{@code interval}；{@code limit} 缺省 100、上限 1000。</p>
 *
 * <p>{@code DELETE /api/admin/klines} 一键清空全部 K 线与锚点，返回清空前的记录数；
 * 成交明细 {@code mf_trade} 不受影响。</p>
 */
public final class AdminKlineHttpHandler implements HttpHandler {

    private static final int MAX_SYMBOL_LENGTH = 32;

    private final KlineService klineService;
    private final SymbolNames symbols;

    public AdminKlineHttpHandler(KlineService klineService, SymbolNames symbols) {
        if (klineService == null) {
            throw new IllegalArgumentException("klineService must not be null");
        }
        if (symbols == null) {
            throw new IllegalArgumentException("symbols must not be null");
        }
        this.klineService = klineService;
        this.symbols = symbols;
    }

    @Override
    public void handle(HttpExchange exchange) throws IOException {
        try {
            String method = exchange.getRequestMethod();
            if ("GET".equalsIgnoreCase(method)) {
                handleList(exchange);
            } else if ("DELETE".equalsIgnoreCase(method)) {
                handleClear(exchange);
            } else {
                exchange.getResponseHeaders().set("Allow", "GET, DELETE");
                KlineJson.writeJson(exchange, 405, KlineJson.errorJson(
                        405, "Method Not Allowed", "only GET and DELETE are supported"));
            }
        } catch (IllegalArgumentException e) {
            KlineJson.writeJson(exchange, 400,
                    KlineJson.errorJson(400, "Bad Request", e.getMessage()));
        } catch (KlineStoreException e) {
            KlineJson.writeJson(exchange, 503,
                    KlineJson.errorJson(503, "Service Unavailable", e.getMessage()));
        } catch (RuntimeException e) {
            String message = e.getMessage() == null
                    ? e.getClass().getSimpleName() : e.getMessage();
            KlineJson.writeJson(exchange, 500,
                    KlineJson.errorJson(500, "Internal Server Error", message));
        } finally {
            exchange.close();
        }
    }

    private void handleList(HttpExchange exchange) throws IOException {
        Map<String, String> params = KlineJson.parseQueryString(
                exchange.getRequestURI().getRawQuery());
        String normalizedSymbol = normalizeUpper(params.get("symbol"));
        // 周期 label 区分大小写（1m = 1 分钟，1M = 1 个月），只做 trim。
        String normalizedInterval = normalizeOptional(params.get("interval"));

        if (normalizedSymbol != null
                && (normalizedSymbol.length() > MAX_SYMBOL_LENGTH
                || !normalizedSymbol.matches("[A-Z0-9-]+"))) {
            KlineJson.writeJson(exchange, 400, KlineJson.klineQueryJson(
                    false, "SYMBOL_INVALID", normalizedSymbol, normalizedInterval, List.of()));
            return;
        }

        KlineInterval parsedInterval = null;
        if (normalizedInterval != null) {
            try {
                parsedInterval = KlineInterval.of(normalizedInterval);
            } catch (IllegalArgumentException e) {
                KlineJson.writeJson(exchange, 400, KlineJson.klineQueryJson(
                        false, "INTERVAL_INVALID", normalizedSymbol, normalizedInterval,
                        List.of()));
                return;
            }
        }

        Integer limit = MarketDataKlineHttpHandler.parseLimit(params, 100);
        if (limit == null || limit <= 0) {
            KlineJson.writeJson(exchange, 400, KlineJson.klineQueryJson(
                    false, "LIMIT_INVALID", normalizedSymbol, normalizedInterval, List.of()));
            return;
        }

        Integer symbolId = null;
        boolean symbolFilterRequested = normalizedSymbol != null;
        if (symbolFilterRequested) {
            symbolId = symbols.resolve(normalizedSymbol);
        }
        try {
            List<Kline> klines;
            if (symbolFilterRequested && symbolId == null) {
                klines = List.of();
            } else {
                klines = klineService.recentKlines(symbolId, parsedInterval, limit);
            }
            String echoInterval = parsedInterval == null
                    ? normalizedInterval : parsedInterval.label();
            KlineJson.writeJson(exchange, 200, KlineJson.klineQueryJson(
                    true, null, normalizedSymbol, echoInterval, klines));
        } catch (KlineStoreException e) {
            KlineJson.writeJson(exchange, 503, KlineJson.klineQueryJson(
                    false, "QUERY_FAILED", normalizedSymbol, normalizedInterval, List.of()));
        } catch (RuntimeException e) {
            KlineJson.writeJson(exchange, 500, KlineJson.klineQueryJson(
                    false, "QUERY_FAILED", normalizedSymbol, normalizedInterval, List.of()));
        }
    }

    private void handleClear(HttpExchange exchange) throws IOException {
        try {
            long deletedCount = klineService.clearKlines();
            KlineJson.writeJson(exchange, 200,
                    KlineJson.klineClearJson(true, null, deletedCount));
        } catch (KlineStoreException e) {
            KlineJson.writeJson(exchange, 503,
                    KlineJson.klineClearJson(false, "CLEAR_FAILED", 0L));
        } catch (RuntimeException e) {
            KlineJson.writeJson(exchange, 500,
                    KlineJson.klineClearJson(false, "CLEAR_FAILED", 0L));
        }
    }

    private static String normalizeUpper(String value) {
        if (value == null) {
            return null;
        }
        String normalized = value.strip().toUpperCase(Locale.ROOT);
        return normalized.isEmpty() ? null : normalized;
    }

    private static String normalizeOptional(String value) {
        if (value == null) {
            return null;
        }
        String normalized = value.strip();
        return normalized.isEmpty() ? null : normalized;
    }
}
