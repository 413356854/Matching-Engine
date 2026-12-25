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
 * 行情 K 线查询 HTTP 接口（marketdata 服务自带 HTTP 端口，默认 9107，替代源实现的
 * Spring {@code MarketDataController}）。
 *
 * <ul>
 *   <li>{@code GET /api/marketdata/klines?symbol=BTCUSDT&interval=1m&limit=100}：
 *       返回最近 N 条 K 线，按 bucket 起点升序（便于直接画图）；</li>
 *   <li>{@code GET /api/marketdata/klines/latest?symbol=BTCUSDT}：
 *       返回内存中各周期当前正在聚合的最新 K 线（实时推送 / 轮询用）。</li>
 * </ul>
 *
 * <p>K 线：{@code symbol} 必填，支持 {@code BTCUSDT}/{@code BTC-USDT}/{@code btc/usdt}；
 * {@code interval} 缺省 {@code 1m}，支持
 * {@code 1m / 5m / 15m / 30m / 1h / 4h / 12h / 1d / 1M}；{@code limit} 缺省 100、上限
 * 1000（由存储层夹取）。周期 label 大小写敏感：{@code 1m} 是 1 分钟，{@code 1M} 是自然月
 * （UTC 每月 1 日对齐）。没有成交的周期不会生成 K 线，返回空列表。</p>
 *
 * <p>成交明细接口不在本处理器：单笔成交记录由 history 服务
 * {@code GET /api/history/trades/user|admin} 提供（数据来自 {@code mf_trade}）。</p>
 */
public final class MarketDataKlineHttpHandler implements HttpHandler {

    public enum Mode {
        /** 最近 N 条 K 线（升序）。 */
        QUERY,
        /** 各周期内存中的最新 K 线。 */
        LATEST
    }

    private static final String DEFAULT_INTERVAL = "1m";

    private final KlineService klineService;
    private final SymbolNames symbols;
    private final Mode mode;

    public MarketDataKlineHttpHandler(KlineService klineService, SymbolNames symbols, Mode mode) {
        if (klineService == null) {
            throw new IllegalArgumentException("klineService must not be null");
        }
        if (symbols == null) {
            throw new IllegalArgumentException("symbols must not be null");
        }
        if (mode == null) {
            throw new IllegalArgumentException("mode must not be null");
        }
        this.klineService = klineService;
        this.symbols = symbols;
        this.mode = mode;
    }

    @Override
    public void handle(HttpExchange exchange) throws IOException {
        try {
            if (!"GET".equalsIgnoreCase(exchange.getRequestMethod())) {
                exchange.getResponseHeaders().set("Allow", "GET");
                KlineJson.writeJson(exchange, 405, KlineJson.errorJson(
                        405, "Method Not Allowed", "only GET is supported"));
                return;
            }
            Map<String, String> params = KlineJson.parseQueryString(
                    exchange.getRequestURI().getRawQuery());
            if (mode == Mode.LATEST) {
                handleLatest(exchange, params);
            } else {
                handleKlines(exchange, params);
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

    private void handleKlines(HttpExchange exchange, Map<String, String> params)
            throws IOException {
        String rawSymbol = params.get("symbol");
        String normalizedSymbol = normalizeUpper(rawSymbol);
        // 周期 label 区分大小写（1m = 1 分钟，1M = 1 个月），只做 trim。
        String intervalRaw = params.get("interval");
        String normalizedInterval = intervalRaw == null || intervalRaw.isBlank()
                ? DEFAULT_INTERVAL
                : intervalRaw.strip();

        if (normalizedSymbol == null) {
            KlineJson.writeJson(exchange, 400, KlineJson.klineQueryJson(
                    false, "SYMBOL_REQUIRED", "", normalizedInterval, List.of()));
            return;
        }
        KlineInterval klineInterval;
        try {
            klineInterval = KlineInterval.of(normalizedInterval);
        } catch (IllegalArgumentException e) {
            KlineJson.writeJson(exchange, 400, KlineJson.klineQueryJson(
                    false, "INTERVAL_INVALID", normalizedSymbol, normalizedInterval, List.of()));
            return;
        }
        Integer limit = parseLimit(params, 100);
        if (limit == null || limit <= 0) {
            KlineJson.writeJson(exchange, 400, KlineJson.klineQueryJson(
                    false, "LIMIT_INVALID", normalizedSymbol, klineInterval.label(), List.of()));
            return;
        }

        Integer symbolId = symbols.resolve(rawSymbol);
        String echoSymbol = symbolId == null ? normalizedSymbol : symbols.name(symbolId);
        try {
            List<Kline> klines = symbolId == null
                    ? List.of()
                    : klineService.klines(symbolId, klineInterval, limit);
            KlineJson.writeJson(exchange, 200, KlineJson.klineQueryJson(
                    true, null, echoSymbol, klineInterval.label(), klines));
        } catch (KlineStoreException e) {
            KlineJson.writeJson(exchange, 503, KlineJson.klineQueryJson(
                    false, "QUERY_FAILED", echoSymbol, klineInterval.label(), List.of()));
        } catch (RuntimeException e) {
            KlineJson.writeJson(exchange, 500, KlineJson.klineQueryJson(
                    false, "QUERY_FAILED", echoSymbol, klineInterval.label(), List.of()));
        }
    }

    private void handleLatest(HttpExchange exchange, Map<String, String> params)
            throws IOException {
        String rawSymbol = params.get("symbol");
        String normalizedSymbol = normalizeUpper(rawSymbol);
        if (normalizedSymbol == null) {
            KlineJson.writeJson(exchange, 400, KlineJson.klineQueryJson(
                    false, "SYMBOL_REQUIRED", "", null, List.of()));
            return;
        }
        Integer symbolId = symbols.resolve(rawSymbol);
        String echoSymbol = symbolId == null ? normalizedSymbol : symbols.name(symbolId);
        try {
            List<Kline> klines = symbolId == null
                    ? List.of()
                    : klineService.latestKlines(symbolId);
            KlineJson.writeJson(exchange, 200, KlineJson.klineQueryJson(
                    true, null, echoSymbol, null, klines));
        } catch (RuntimeException e) {
            KlineJson.writeJson(exchange, 500, KlineJson.klineQueryJson(
                    false, "QUERY_FAILED", echoSymbol, null, List.of()));
        }
    }

    static Integer parseLimit(Map<String, String> params, int defaultValue) {
        String raw = params.get("limit");
        if (raw == null || raw.isBlank()) {
            return defaultValue;
        }
        try {
            return Integer.parseInt(raw.trim());
        } catch (NumberFormatException e) {
            return null;
        }
    }

    private static String normalizeUpper(String value) {
        if (value == null) {
            return null;
        }
        String normalized = value.strip().toUpperCase(Locale.ROOT);
        return normalized.isEmpty() ? null : normalized;
    }
}
