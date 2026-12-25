package com.exchange.marketdata.http;

import com.exchange.marketdata.kline.SymbolNames;
import com.exchange.marketdata.trade.RecentTradeCache;
import com.exchange.marketdata.trade.TradeRecord;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpHandler;
import java.io.IOException;
import java.util.List;
import java.util.Locale;
import java.util.Map;

/**
 * 最新成交查询 HTTP 接口（对应源实现的 {@code MarketDataController.trades}）。
 *
 * <p>{@code GET /api/marketdata/trades?symbol=BTCUSDT&limit=50} 返回交易对内存缓存中的
 * 最近 N 笔成交（最新在前）；{@code symbol} 必填，支持 {@code BTCUSDT}/{@code BTC-USDT}/
 * {@code btc/usdt}；{@code limit} 缺省 50、超过缓存容量（50）按容量截断。只读内存缓存，
 * 不查询 QuestDB；历史成交明细仍由 history 服务提供。</p>
 */
public final class MarketDataTradeHttpHandler implements HttpHandler {

    private static final int DEFAULT_LIMIT = RecentTradeCache.CAPACITY;

    private final RecentTradeCache tradeCache;
    private final SymbolNames symbols;

    public MarketDataTradeHttpHandler(RecentTradeCache tradeCache, SymbolNames symbols) {
        if (tradeCache == null) {
            throw new IllegalArgumentException("tradeCache must not be null");
        }
        if (symbols == null) {
            throw new IllegalArgumentException("symbols must not be null");
        }
        this.tradeCache = tradeCache;
        this.symbols = symbols;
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
            handleTrades(exchange, params);
        } catch (IllegalArgumentException e) {
            KlineJson.writeJson(exchange, 400,
                    KlineJson.errorJson(400, "Bad Request", e.getMessage()));
        } catch (RuntimeException e) {
            String message = e.getMessage() == null
                    ? e.getClass().getSimpleName() : e.getMessage();
            KlineJson.writeJson(exchange, 500,
                    KlineJson.errorJson(500, "Internal Server Error", message));
        } finally {
            exchange.close();
        }
    }

    private void handleTrades(HttpExchange exchange, Map<String, String> params)
            throws IOException {
        String rawSymbol = params.get("symbol");
        String normalizedSymbol = normalizeUpper(rawSymbol);
        if (normalizedSymbol == null) {
            KlineJson.writeJson(exchange, 400, KlineJson.tradeQueryJson(
                    false, "SYMBOL_REQUIRED", "", List.of()));
            return;
        }
        Integer limit = MarketDataKlineHttpHandler.parseLimit(params, DEFAULT_LIMIT);
        if (limit == null || limit <= 0) {
            KlineJson.writeJson(exchange, 400, KlineJson.tradeQueryJson(
                    false, "LIMIT_INVALID", normalizedSymbol, List.of()));
            return;
        }
        Integer symbolId = symbols.resolve(rawSymbol);
        String echoSymbol = symbolId == null ? normalizedSymbol : symbols.name(symbolId);
        try {
            List<TradeRecord> trades = symbolId == null
                    ? List.of()
                    : tradeCache.recent(symbolId, limit);
            KlineJson.writeJson(exchange, 200,
                    KlineJson.tradeQueryJson(true, null, echoSymbol, trades));
        } catch (RuntimeException e) {
            KlineJson.writeJson(exchange, 500, KlineJson.tradeQueryJson(
                    false, "QUERY_FAILED", echoSymbol, List.of()));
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
