package com.exchange.marketdata.http;

import static org.assertj.core.api.Assertions.assertThat;

import com.exchange.common.history.TradeHistoryRecord;
import com.exchange.common.market.Side;
import com.exchange.marketdata.kline.SymbolNames;
import com.exchange.marketdata.trade.RecentTradeCache;
import com.sun.net.httpserver.HttpServer;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

class TradeHttpHandlerTest {

    private static final SymbolNames SYMBOLS =
            SymbolNames.fromMap(Map.of(1, "BTCUSDT", 2, "ETHUSDT"));

    private static HttpServer startServer(RecentTradeCache cache) throws Exception {
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/api/marketdata/trades",
                new MarketDataTradeHttpHandler(cache, SYMBOLS));
        server.start();
        return server;
    }

    private static HttpResponse<String> get(String url) throws Exception {
        return HttpClient.newHttpClient().send(
                HttpRequest.newBuilder(URI.create(url)).GET().build(),
                HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
    }

    private static HttpResponse<String> post(String url) throws Exception {
        return HttpClient.newHttpClient().send(
                HttpRequest.newBuilder(URI.create(url))
                        .POST(HttpRequest.BodyPublishers.noBody())
                        .build(),
                HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
    }

    @Test
    void servesRecentTradesNewestFirstWithValidation() throws Exception {
        RecentTradeCache cache = new RecentTradeCache();
        cache.add(List.of(
                new TradeHistoryRecord(1L, 1, 100L, 2L, 200L, 10L, 11L,
                        Side.BUY.code(), 1_700_000_000_000_000L),
                new TradeHistoryRecord(2L, 1, 101L, 3L, 303L, 12L, 13L,
                        Side.SELL.code(), 1_700_000_001_000_000L),
                new TradeHistoryRecord(3L, 2, 50L, 1L, 50L, 14L, 15L,
                        Side.BUY.code(), 1_700_000_002_000_000L)));
        HttpServer server = startServer(cache);
        try {
            String base = "http://127.0.0.1:" + server.getAddress().getPort();

            HttpResponse<String> ok = get(base
                    + "/api/marketdata/trades?symbol=btc/usdt&limit=10");
            assertThat(ok.statusCode()).isEqualTo(200);
            assertThat(ok.body())
                    .startsWith("{\"success\":true,\"reason\":null,\"symbol\":\"BTCUSDT\","
                            + "\"trades\":[")
                    .contains("\"tradeId\":2", "\"price\":101", "\"quantity\":3",
                            "\"amount\":303", "\"takerSide\":\"SELL\"",
                            "\"executedAt\":\"2023-11-14T22:13:21Z\"")
                    .contains("\"tradeId\":1", "\"takerSide\":\"BUY\"");
            assertThat(ok.body().indexOf("\"tradeId\":2"))
                    .isLessThan(ok.body().indexOf("\"tradeId\":1"));

            HttpResponse<String> limited = get(base
                    + "/api/marketdata/trades?symbol=BTCUSDT&limit=1");
            assertThat(limited.statusCode()).isEqualTo(200);
            assertThat(limited.body())
                    .contains("\"tradeId\":2")
                    .doesNotContain("\"tradeId\":1", "\"tradeId\":3");

            HttpResponse<String> unknown = get(base
                    + "/api/marketdata/trades?symbol=DOGE-USDT");
            assertThat(unknown.statusCode()).isEqualTo(200);
            assertThat(unknown.body())
                    .contains("\"success\":true", "\"symbol\":\"DOGE-USDT\",\"trades\":[]");

            HttpResponse<String> missing = get(base + "/api/marketdata/trades");
            assertThat(missing.statusCode()).isEqualTo(400);
            assertThat(missing.body()).contains("\"reason\":\"SYMBOL_REQUIRED\"");

            HttpResponse<String> badLimit = get(base
                    + "/api/marketdata/trades?symbol=BTCUSDT&limit=0");
            assertThat(badLimit.statusCode()).isEqualTo(400);
            assertThat(badLimit.body()).contains("\"reason\":\"LIMIT_INVALID\"");

            HttpResponse<String> nonNumeric = get(base
                    + "/api/marketdata/trades?symbol=BTCUSDT&limit=abc");
            assertThat(nonNumeric.statusCode()).isEqualTo(400);
            assertThat(nonNumeric.body()).contains("\"reason\":\"LIMIT_INVALID\"");

            HttpResponse<String> post = post(base + "/api/marketdata/trades?symbol=BTCUSDT");
            assertThat(post.statusCode()).isEqualTo(405);
            assertThat(post.headers().firstValue("Allow")).contains("GET");
        } finally {
            server.stop(0);
        }
    }
}
