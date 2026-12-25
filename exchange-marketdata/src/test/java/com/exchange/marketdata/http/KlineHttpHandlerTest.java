package com.exchange.marketdata.http;

import static org.assertj.core.api.Assertions.assertThat;

import com.exchange.common.kline.Kline;
import com.exchange.common.kline.KlineAnchor;
import com.exchange.common.kline.KlineInterval;
import com.exchange.common.kline.KlineRepository;
import com.exchange.common.kline.KlineStoreException;
import com.exchange.common.market.MarketDataTick;
import com.exchange.marketdata.kline.InMemoryKlineRepository;
import com.exchange.marketdata.kline.KlineAggregator;
import com.exchange.marketdata.kline.KlineServiceImpl;
import com.exchange.marketdata.kline.SymbolNames;
import com.sun.net.httpserver.HttpServer;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

class KlineHttpHandlerTest {

    private static final SymbolNames SYMBOLS =
            SymbolNames.fromMap(Map.of(1, "BTCUSDT", 2, "ETHUSDT"));
    private static final KlineInterval M1 = KlineInterval.ONE_MINUTE;
    private static final KlineInterval M5 = KlineInterval.FIVE_MINUTES;

    private static long micros(String iso) {
        return KlineInterval.toMicros(Instant.parse(iso));
    }

    private static MarketDataTick tick(
            int symbolId, long ts, long open, long high, long low, long close,
            long qty, long amount, int trades) {
        return new MarketDataTick(
                symbolId, ts, open, high, low, close, qty, amount, trades);
    }

    private static KlineServiceImpl service(KlineRepository repository) {
        return new KlineServiceImpl(
                new KlineAggregator(List.of(M1, M5)), repository, SYMBOLS, 1_000L);
    }

    private static HttpServer startServer(KlineServiceImpl service) throws Exception {
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/api/marketdata/klines",
                new MarketDataKlineHttpHandler(
                        service, SYMBOLS, MarketDataKlineHttpHandler.Mode.QUERY));
        server.createContext("/api/marketdata/klines/latest",
                new MarketDataKlineHttpHandler(
                        service, SYMBOLS, MarketDataKlineHttpHandler.Mode.LATEST));
        server.createContext("/api/admin/klines", new AdminKlineHttpHandler(service, SYMBOLS));
        server.start();
        return server;
    }

    private static HttpResponse<String> get(String url) throws Exception {
        return HttpClient.newHttpClient().send(
                HttpRequest.newBuilder(URI.create(url)).GET().build(),
                HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
    }

    private static HttpResponse<String> send(String url, String method) throws Exception {
        return HttpClient.newHttpClient().send(
                HttpRequest.newBuilder(URI.create(url))
                        .method(method, HttpRequest.BodyPublishers.noBody())
                        .build(),
                HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
    }

    @Test
    void servesMarketDataKlineQueriesAndValidation() throws Exception {
        InMemoryKlineRepository repository = new InMemoryKlineRepository();
        KlineServiceImpl service = service(repository);
        service.onTick(0, 1L,
                tick(1, micros("2026-12-21T10:00:10Z"), 100, 102, 99, 101, 10, 1_000, 2));
        service.onTick(0, 2L,
                tick(1, micros("2026-12-21T10:01:10Z"), 101, 105, 100, 104, 5, 505, 1));
        service.flushPending();
        HttpServer server = startServer(service);
        try {
            String base = "http://127.0.0.1:" + server.getAddress().getPort();

            HttpResponse<String> ok = get(base
                    + "/api/marketdata/klines?symbol=BTC-USDT&interval=1m&limit=10");
            assertThat(ok.statusCode()).isEqualTo(200);
            assertThat(ok.body())
                    .startsWith("{\"success\":true,\"reason\":null,\"symbol\":\"BTCUSDT\","
                            + "\"interval\":\"1m\",\"klines\":[")
                    .contains("\"openPrice\":100")
                    .contains("\"openPrice\":101")
                    .contains("\"bucketStart\":\"2026-12-21T10:00:00Z\"")
                    .contains("\"bucketStartMicros\":");
            assertThat(ok.body().indexOf("\"openPrice\":100"))
                    .isLessThan(ok.body().indexOf("\"openPrice\":101"));

            HttpResponse<String> monthly = get(base
                    + "/api/marketdata/klines?symbol=BTCUSDT&interval=1M");
            assertThat(monthly.statusCode()).isEqualTo(200);
            assertThat(monthly.body()).contains("\"interval\":\"1M\"", "\"klines\":[]");

            HttpResponse<String> unknown = get(base
                    + "/api/marketdata/klines?symbol=DOGE-USDT&interval=1m");
            assertThat(unknown.statusCode()).isEqualTo(200);
            assertThat(unknown.body())
                    .contains("\"symbol\":\"DOGE-USDT\"", "\"klines\":[]");

            HttpResponse<String> missingSymbol = get(base + "/api/marketdata/klines");
            assertThat(missingSymbol.statusCode()).isEqualTo(400);
            assertThat(missingSymbol.body()).contains("\"reason\":\"SYMBOL_REQUIRED\"");

            HttpResponse<String> badInterval = get(base
                    + "/api/marketdata/klines?symbol=BTCUSDT&interval=2m");
            assertThat(badInterval.statusCode()).isEqualTo(400);
            assertThat(badInterval.body()).contains("\"reason\":\"INTERVAL_INVALID\"");

            HttpResponse<String> badLimit = get(base
                    + "/api/marketdata/klines?symbol=BTCUSDT&limit=0");
            assertThat(badLimit.statusCode()).isEqualTo(400);
            assertThat(badLimit.body()).contains("\"reason\":\"LIMIT_INVALID\"");

            HttpResponse<String> nonNumericLimit = get(base
                    + "/api/marketdata/klines?symbol=BTCUSDT&limit=abc");
            assertThat(nonNumericLimit.statusCode()).isEqualTo(400);
            assertThat(nonNumericLimit.body()).contains("\"reason\":\"LIMIT_INVALID\"");

            HttpResponse<String> latest = get(base
                    + "/api/marketdata/klines/latest?symbol=btc/usdt");
            assertThat(latest.statusCode()).isEqualTo(200);
            assertThat(latest.body())
                    .startsWith("{\"success\":true,\"reason\":null,\"symbol\":\"BTCUSDT\"")
                    .contains("\"interval\":\"1m\"")
                    .contains("\"interval\":\"5m\"")
                    .contains("\"openPrice\":101");

            HttpResponse<String> latestMissing = get(base + "/api/marketdata/klines/latest");
            assertThat(latestMissing.statusCode()).isEqualTo(400);
            assertThat(latestMissing.body()).contains("\"reason\":\"SYMBOL_REQUIRED\"");

            HttpResponse<String> post = send(base + "/api/marketdata/klines", "POST");
            assertThat(post.statusCode()).isEqualTo(405);
            assertThat(post.headers().firstValue("Allow")).contains("GET");
        } finally {
            server.stop(0);
            service.close();
        }
    }

    @Test
    void servesAdminKlineListAndClear() throws Exception {
        InMemoryKlineRepository repository = new InMemoryKlineRepository();
        KlineServiceImpl service = service(repository);
        service.onTick(0, 1L,
                tick(1, micros("2026-12-21T10:00:10Z"), 100, 102, 99, 101, 10, 1_000, 2));
        service.onTick(0, 2L,
                tick(1, micros("2026-12-21T10:01:10Z"), 101, 105, 100, 104, 5, 505, 1));
        service.flushPending();
        HttpServer server = startServer(service);
        try {
            String base = "http://127.0.0.1:" + server.getAddress().getPort();

            HttpResponse<String> all = get(base + "/api/admin/klines?limit=10");
            assertThat(all.statusCode()).isEqualTo(200);
            assertThat(all.body())
                    .startsWith("{\"success\":true,\"reason\":null,\"symbol\":null,"
                            + "\"interval\":null,\"klines\":[")
                    .contains("\"openPrice\":101")
                    .contains("\"openPrice\":100");
            // 管理端按 bucket 起点倒序：10:01 在 10:00 之前。
            assertThat(all.body().indexOf("\"openPrice\":101"))
                    .isLessThan(all.body().indexOf("\"openPrice\":100"));

            HttpResponse<String> filtered = get(base
                    + "/api/admin/klines?symbol=BTC-USDT&interval=1m&limit=10");
            assertThat(filtered.statusCode()).isEqualTo(200);
            assertThat(filtered.body())
                    .contains("\"symbol\":\"BTC-USDT\"")
                    .contains("\"interval\":\"1m\"")
                    .contains("\"openPrice\":100")
                    .contains("\"openPrice\":101");

            HttpResponse<String> badSymbol = get(base + "/api/admin/klines?symbol=BTC$");
            assertThat(badSymbol.statusCode()).isEqualTo(400);
            assertThat(badSymbol.body()).contains("\"reason\":\"SYMBOL_INVALID\"");

            HttpResponse<String> badInterval = get(base + "/api/admin/klines?interval=2m");
            assertThat(badInterval.statusCode()).isEqualTo(400);
            assertThat(badInterval.body()).contains("\"reason\":\"INTERVAL_INVALID\"");

            HttpResponse<String> badLimit = get(base + "/api/admin/klines?limit=-1");
            assertThat(badLimit.statusCode()).isEqualTo(400);
            assertThat(badLimit.body()).contains("\"reason\":\"LIMIT_INVALID\"");

            HttpResponse<String> post = send(base + "/api/admin/klines", "POST");
            assertThat(post.statusCode()).isEqualTo(405);
            assertThat(post.headers().firstValue("Allow")).contains("GET, DELETE");

            HttpResponse<String> cleared = send(base + "/api/admin/klines", "DELETE");
            assertThat(cleared.statusCode()).isEqualTo(200);
            assertThat(cleared.body())
                    .isEqualTo("{\"success\":true,\"reason\":null,\"deletedCount\":3}");

            HttpResponse<String> afterClear = get(base + "/api/marketdata/klines?symbol=BTCUSDT");
            assertThat(afterClear.statusCode()).isEqualTo(200);
            assertThat(afterClear.body()).contains("\"klines\":[]");
            HttpResponse<String> latestAfterClear = get(base
                    + "/api/marketdata/klines/latest?symbol=BTCUSDT");
            assertThat(latestAfterClear.body()).contains("\"klines\":[]");
        } finally {
            server.stop(0);
            service.close();
        }
    }

    @Test
    void returns503WhenKlineStoreUnavailable() throws Exception {
        KlineServiceImpl service = service(new UnavailableRepository());
        HttpServer server = startServer(service);
        try {
            String base = "http://127.0.0.1:" + server.getAddress().getPort();

            HttpResponse<String> query = get(base
                    + "/api/marketdata/klines?symbol=BTCUSDT&interval=1m");
            assertThat(query.statusCode()).isEqualTo(503);
            assertThat(query.body())
                    .contains("\"success\":false", "\"reason\":\"QUERY_FAILED\"");

            HttpResponse<String> adminQuery = get(base + "/api/admin/klines?symbol=BTCUSDT");
            assertThat(adminQuery.statusCode()).isEqualTo(503);
            assertThat(adminQuery.body()).contains("\"reason\":\"QUERY_FAILED\"");

            HttpResponse<String> clear = send(base + "/api/admin/klines", "DELETE");
            assertThat(clear.statusCode()).isEqualTo(503);
            assertThat(clear.body()).contains("\"reason\":\"CLEAR_FAILED\"");
        } finally {
            server.stop(0);
            service.close();
        }
    }

    private static final class UnavailableRepository implements KlineRepository {

        @Override
        public KlineAnchor findAnchor(int symbolId, KlineInterval interval) {
            throw new KlineStoreException("questdb unavailable");
        }

        @Override
        public Kline findLatestKline(int symbolId, KlineInterval interval) {
            throw new KlineStoreException("questdb unavailable");
        }

        @Override
        public List<Kline> findKlinesBetween(
                int symbolId, KlineInterval interval, long fromMicros, long toMicros) {
            throw new KlineStoreException("questdb unavailable");
        }

        @Override
        public List<Kline> findKlines(int symbolId, KlineInterval interval, int limit) {
            throw new KlineStoreException("questdb unavailable");
        }

        @Override
        public List<Kline> findRecentKlines(
                Integer symbolId, KlineInterval interval, int limit) {
            throw new KlineStoreException("questdb unavailable");
        }

        @Override
        public void insertKlines(List<Kline> klines) {
            throw new KlineStoreException("questdb unavailable");
        }

        @Override
        public void upsertAnchors(List<KlineAnchor> anchors) {
            throw new KlineStoreException("questdb unavailable");
        }

        @Override
        public long truncateKlines() {
            throw new KlineStoreException("questdb unavailable");
        }
    }
}
