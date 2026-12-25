package com.exchange.history;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.sun.net.httpserver.HttpServer;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;

class HistoryTradeHttpHandlerTest {

    @Test
    void parsesUserTradeQueryWithFilters() {
        HistoryTradeQuery query = HistoryTradeHttpHandler.parseQuery(
                HistoryHttpSupport.parseQueryString(
                        "userId=101&symbol=ETH-USDT&tradeId=800003&orderId=700003"
                                + "&from=2020-01-01&to=1577836830000000"
                                + "&page=1&size=50"),
                HistoryTradeQuery.Scope.USER);

        assertThat(query.scope()).isEqualTo(HistoryTradeQuery.Scope.USER);
        assertThat(query.userId()).isEqualTo(101L);
        assertThat(query.symbol()).isEqualTo("ETH-USDT");
        assertThat(query.tradeId()).isEqualTo(800003L);
        assertThat(query.orderId()).isEqualTo(700003L);
        assertThat(query.fromMicros()).isEqualTo(1_577_836_800_000_000L);
        assertThat(query.toMicros()).isEqualTo(1_577_836_830_000_000L);
        assertThat(query.page()).isEqualTo(1);
        assertThat(query.size()).isEqualTo(50);
    }

    @Test
    void userTradeQueryRequiresPositiveUserId() {
        assertThatThrownBy(() -> HistoryTradeHttpHandler.parseQuery(
                Map.of(), HistoryTradeQuery.Scope.USER))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("userId");
        assertThatThrownBy(() -> HistoryTradeHttpHandler.parseQuery(
                Map.of("userId", "0"), HistoryTradeQuery.Scope.USER))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("userId");
    }

    @Test
    void adminTradeQueryAllowsMissingUserIdAndRejectsBadValues() {
        HistoryTradeQuery query = HistoryTradeHttpHandler.parseQuery(
                Map.of(), HistoryTradeQuery.Scope.ADMIN);
        assertThat(query.userId()).isZero();
        assertThat(query.page()).isZero();
        assertThat(query.size()).isEqualTo(20);

        assertThatThrownBy(() -> HistoryTradeHttpHandler.parseQuery(
                Map.of("tradeId", "abc"), HistoryTradeQuery.Scope.ADMIN))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("tradeId");
        assertThatThrownBy(() -> HistoryTradeHttpHandler.parseQuery(
                Map.of("from", "bad-date"), HistoryTradeQuery.Scope.ADMIN))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("from");
    }

    @Test
    void serializesTradePageWithOptionalUserFields() {
        HistoryTradePage page = new HistoryTradePage(
                List.of(
                        new HistoryTradeItem(
                                800002L, "BTCUSDT", "BUY", 99L, 1L, 99L,
                                700009L, 700001L, 1_577_836_820_000_000L,
                                "MAKER", "SELL", 700001L),
                        new HistoryTradeItem(
                                800001L, "BTCUSDT", "BUY", 100L, 2L, 200L,
                                700003L, 700002L, 1_577_836_810_000_000L,
                                null, null, null)),
                0, 20, 2L);

        assertThat(HistoryTradeHttpHandler.toJson(page)).isEqualTo(
                "{\"items\":[{\"tradeId\":800002,\"symbol\":\"BTCUSDT\","
                        + "\"takerSide\":\"BUY\",\"price\":99,\"quantity\":1,\"amount\":99,"
                        + "\"takerOrderId\":700009,\"makerOrderId\":700001,"
                        + "\"executedAtMicros\":1577836820000000,"
                        + "\"role\":\"MAKER\",\"userSide\":\"SELL\",\"userOrderId\":700001},"
                        + "{\"tradeId\":800001,\"symbol\":\"BTCUSDT\","
                        + "\"takerSide\":\"BUY\",\"price\":100,\"quantity\":2,\"amount\":200,"
                        + "\"takerOrderId\":700003,\"makerOrderId\":700002,"
                        + "\"executedAtMicros\":1577836810000000,"
                        + "\"role\":null,\"userSide\":null,\"userOrderId\":null}],"
                        + "\"page\":0,\"size\":20,\"total\":2}");
    }

    @Test
    void servesUserAndAdminTradeEndpointsOverHttp() throws Exception {
        HistoryTradeItem item = new HistoryTradeItem(
                800001L, "BTCUSDT", "BUY", 100L, 2L, 200L,
                700003L, 700002L, 1_577_836_810_000_000L,
                "TAKER", "BUY", 700003L);
        AtomicReference<HistoryTradeQuery> captured = new AtomicReference<>();
        HistoryTradeQueryPort port = query -> {
            captured.set(query);
            return new HistoryTradePage(List.of(item), query.page(), query.size(), 1L);
        };
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/api/history/trades/user",
                new HistoryTradeHttpHandler(port, HistoryTradeQuery.Scope.USER));
        server.createContext("/api/history/trades/admin",
                new HistoryTradeHttpHandler(port, HistoryTradeQuery.Scope.ADMIN));
        server.start();
        try {
            String base = "http://127.0.0.1:" + server.getAddress().getPort();
            HttpClient http = HttpClient.newHttpClient();

            HttpResponse<String> ok = http.send(HttpRequest.newBuilder(
                    URI.create(base + "/api/history/trades/user?userId=101&symbol=BTC-USDT"))
                    .GET().build(), HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
            assertThat(ok.statusCode()).isEqualTo(200);
            assertThat(ok.body())
                    .contains("\"tradeId\":800001")
                    .contains("\"role\":\"TAKER\"")
                    .contains("\"total\":1");
            assertThat(captured.get().scope()).isEqualTo(HistoryTradeQuery.Scope.USER);
            assertThat(captured.get().userId()).isEqualTo(101L);

            HttpResponse<String> missingUser = http.send(HttpRequest.newBuilder(
                    URI.create(base + "/api/history/trades/user"))
                    .GET().build(), HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
            assertThat(missingUser.statusCode()).isEqualTo(400);
            assertThat(missingUser.body())
                    .contains("\"status\":400")
                    .contains("userId");

            HttpResponse<String> admin = http.send(HttpRequest.newBuilder(
                    URI.create(base + "/api/history/trades/admin?orderId=700003"))
                    .GET().build(), HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
            assertThat(admin.statusCode()).isEqualTo(200);
            assertThat(captured.get().scope()).isEqualTo(HistoryTradeQuery.Scope.ADMIN);
            assertThat(captured.get().orderId()).isEqualTo(700003L);

            HttpResponse<String> post = http.send(HttpRequest.newBuilder(
                    URI.create(base + "/api/history/trades/admin"))
                    .POST(HttpRequest.BodyPublishers.noBody())
                    .build(), HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
            assertThat(post.statusCode()).isEqualTo(405);
            assertThat(post.headers().firstValue("Allow")).contains("GET");
        } finally {
            server.stop(0);
        }
    }

    @Test
    void returns503WhenQuestDbUnavailable() throws Exception {
        HistoryTradeQueryPort port = query -> {
            throw new QuestDbException("cannot connect to questdb");
        };
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/api/history/trades/user",
                new HistoryTradeHttpHandler(port, HistoryTradeQuery.Scope.USER));
        server.start();
        try {
            HttpResponse<String> response = HttpClient.newHttpClient().send(
                    HttpRequest.newBuilder(URI.create(
                            "http://127.0.0.1:" + server.getAddress().getPort()
                                    + "/api/history/trades/user?userId=101"))
                            .GET().build(),
                    HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
            assertThat(response.statusCode()).isEqualTo(503);
            assertThat(response.body()).contains("\"status\":503");
        } finally {
            server.stop(0);
        }
    }
}
