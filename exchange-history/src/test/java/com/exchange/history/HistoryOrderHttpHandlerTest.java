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

class HistoryOrderHttpHandlerTest {

    @Test
    void parsesUserQueryWithDefaultsAndTimestampFormats() {
        HistoryOrderQuery query = HistoryOrderHttpHandler.parseQuery(
                HistoryOrderHttpHandler.parseQueryString(
                        "userId=101&symbol=BTC-USDT&status=FILLED,CANCELED&orderId=42"
                                + "&from=2023-11-14T22:13:20Z&to=2026-12-20T00:00:00Z"),
                HistoryOrderQuery.Scope.USER);

        assertThat(query.scope()).isEqualTo(HistoryOrderQuery.Scope.USER);
        assertThat(query.userId()).isEqualTo(101L);
        assertThat(query.symbol()).isEqualTo("BTC-USDT");
        assertThat(query.statuses()).containsExactly("FILLED", "CANCELED");
        assertThat(query.orderId()).isEqualTo(42L);
        assertThat(query.fromMicros()).isEqualTo(1_700_000_000_000_000L);
        assertThat(query.toMicros()).isEqualTo(1_797_724_800_000_000L);
        assertThat(query.page()).isZero();
        assertThat(query.size()).isEqualTo(20);
    }

    @Test
    void userQueryRequiresPositiveUserId() {
        assertThatThrownBy(() -> HistoryOrderHttpHandler.parseQuery(
                Map.of(), HistoryOrderQuery.Scope.USER))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("userId");
        assertThatThrownBy(() -> HistoryOrderHttpHandler.parseQuery(
                Map.of("userId", "0"), HistoryOrderQuery.Scope.USER))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("userId");
    }

    @Test
    void adminQueryAllowsMissingUserId() {
        HistoryOrderQuery query = HistoryOrderHttpHandler.parseQuery(
                Map.of("page", "2", "size", "50", "status", "ALL"),
                HistoryOrderQuery.Scope.ADMIN);

        assertThat(query.userId()).isZero();
        assertThat(query.statuses()).isEmpty();
        assertThat(query.page()).isEqualTo(2);
        assertThat(query.size()).isEqualTo(50);
    }

    @Test
    void parsesIsoDateAndOffsetAndRejectsBadValues() {
        assertThat(HistoryOrderHttpHandler.parseTimestampMicros("2026-12-20", "from"))
                .isEqualTo(1_797_724_800_000_000L);
        assertThat(HistoryOrderHttpHandler.parseTimestampMicros("2026-12-20T08:00:00+08:00", "from"))
                .isEqualTo(1_797_724_800_000_000L);
        assertThat(HistoryOrderHttpHandler.parseTimestampMicros(" ", "from")).isNull();
        assertThatThrownBy(() -> HistoryOrderHttpHandler.parseTimestampMicros("not-a-date", "from"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("from");
        assertThatThrownBy(() -> HistoryOrderHttpHandler.parseQuery(
                Map.of("userId", "abc"), HistoryOrderQuery.Scope.ADMIN))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("userId");
        assertThatThrownBy(() -> HistoryOrderHttpHandler.parseQuery(
                Map.of("page", "1.5"), HistoryOrderQuery.Scope.ADMIN))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("page");
    }

    @Test
    void serializesPageAsJson() {
        HistoryOrderPage page = new HistoryOrderPage(
                List.of(new HistoryOrderItem(
                        42L, 101L, "BTCUSDT", "SELL", "CANCELED",
                        99L, 10L, 4L, 6L,
                        1_700_000_000_000_000L, 1_700_000_000_005_000L)),
                0, 20, 1L);

        assertThat(HistoryOrderHttpHandler.toJson(page)).isEqualTo(
                "{\"items\":[{\"orderId\":42,\"userId\":101,\"symbol\":\"BTCUSDT\","
                        + "\"side\":\"SELL\",\"status\":\"CANCELED\",\"price\":99,"
                        + "\"quantity\":10,\"filledQuantity\":4,\"remainingQuantity\":6,"
                        + "\"createdAtMicros\":1700000000000000,"
                        + "\"updatedAtMicros\":1700000000005000}],"
                        + "\"page\":0,\"size\":20,\"total\":1}");
        assertThat(HistoryOrderHttpHandler.escapeJson("a\"b\\c\n"))
                .isEqualTo("a\\\"b\\\\c\\n");
    }

    @Test
    void servesUserAndAdminEndpointsOverHttp() throws Exception {
        HistoryOrderItem item = new HistoryOrderItem(
                42L, 101L, "BTCUSDT", "BUY", "FILLED",
                100L, 5L, 5L, 0L, 1_700_000_000_000_000L, 1_700_000_000_001_000L);
        AtomicReference<HistoryOrderQuery> captured = new AtomicReference<>();
        HistoryOrderQueryPort port = query -> {
            captured.set(query);
            return new HistoryOrderPage(List.of(item), query.page(), query.size(), 1L);
        };
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/api/history/orders/user",
                new HistoryOrderHttpHandler(port, HistoryOrderQuery.Scope.USER));
        server.createContext("/api/history/orders/admin",
                new HistoryOrderHttpHandler(port, HistoryOrderQuery.Scope.ADMIN));
        server.start();
        try {
            String base = "http://127.0.0.1:" + server.getAddress().getPort();
            HttpClient http = HttpClient.newHttpClient();

            HttpResponse<String> ok = http.send(HttpRequest.newBuilder(
                    URI.create(base + "/api/history/orders/user?userId=101&page=0&size=20"))
                    .GET().build(), HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
            assertThat(ok.statusCode()).isEqualTo(200);
            assertThat(ok.headers().firstValue("Content-Type"))
                    .hasValueSatisfying(value -> assertThat(value).contains("application/json"));
            assertThat(ok.body()).contains("\"orderId\":42").contains("\"total\":1");
            assertThat(captured.get().scope()).isEqualTo(HistoryOrderQuery.Scope.USER);
            assertThat(captured.get().userId()).isEqualTo(101L);

            HttpResponse<String> missingUser = http.send(HttpRequest.newBuilder(
                    URI.create(base + "/api/history/orders/user"))
                    .GET().build(), HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
            assertThat(missingUser.statusCode()).isEqualTo(400);
            assertThat(missingUser.body())
                    .contains("\"status\":400")
                    .contains("userId");

            HttpResponse<String> admin = http.send(HttpRequest.newBuilder(
                    URI.create(base + "/api/history/orders/admin?userId=202&status=FILLED"))
                    .GET().build(), HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
            assertThat(admin.statusCode()).isEqualTo(200);
            assertThat(captured.get().scope()).isEqualTo(HistoryOrderQuery.Scope.ADMIN);
            assertThat(captured.get().userId()).isEqualTo(202L);

            HttpResponse<String> post = http.send(HttpRequest.newBuilder(
                    URI.create(base + "/api/history/orders/admin"))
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
        HistoryOrderQueryPort port = query -> {
            throw new QuestDbException("cannot connect to questdb");
        };
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/api/history/orders/user",
                new HistoryOrderHttpHandler(port, HistoryOrderQuery.Scope.USER));
        server.start();
        try {
            HttpResponse<String> response = HttpClient.newHttpClient().send(
                    HttpRequest.newBuilder(URI.create(
                            "http://127.0.0.1:" + server.getAddress().getPort()
                                    + "/api/history/orders/user?userId=101"))
                            .GET().build(),
                    HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
            assertThat(response.statusCode()).isEqualTo(503);
            assertThat(response.body())
                    .contains("\"status\":503")
                    .contains("cannot connect to questdb");
        } finally {
            server.stop(0);
        }
    }
}
