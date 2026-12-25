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

class HistoryFundsFlowHttpHandlerTest {

    @Test
    void parsesUserFundsFlowQueryWithFilters() {
        HistoryFundsFlowQuery query = HistoryFundsFlowHttpHandler.parseQuery(
                HistoryHttpSupport.parseQueryString(
                        "userId=101&account=usdt&op=FREEZE,SETTLE"
                                + "&orderId=42&tradeId=900"
                                + "&from=2020-01-01&to=1577836830000000"
                                + "&page=1&size=50"),
                HistoryFundsFlowQuery.Scope.USER);

        assertThat(query.scope()).isEqualTo(HistoryFundsFlowQuery.Scope.USER);
        assertThat(query.userId()).isEqualTo(101L);
        assertThat(query.account()).isEqualTo("usdt");
        assertThat(query.ops()).containsExactly("FREEZE", "SETTLE");
        assertThat(query.orderId()).isEqualTo(42L);
        assertThat(query.tradeId()).isEqualTo(900L);
        assertThat(query.fromMicros()).isEqualTo(1_577_836_800_000_000L);
        assertThat(query.toMicros()).isEqualTo(1_577_836_830_000_000L);
        assertThat(query.page()).isEqualTo(1);
        assertThat(query.size()).isEqualTo(50);
    }

    @Test
    void userFundsFlowQueryRequiresPositiveUserId() {
        assertThatThrownBy(() -> HistoryFundsFlowHttpHandler.parseQuery(
                Map.of(), HistoryFundsFlowQuery.Scope.USER))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("userId");
        assertThatThrownBy(() -> HistoryFundsFlowHttpHandler.parseQuery(
                Map.of("userId", "0"), HistoryFundsFlowQuery.Scope.USER))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("userId");
    }

    @Test
    void adminFundsFlowQueryAllowsMissingUserIdAndRejectsBadValues() {
        HistoryFundsFlowQuery query = HistoryFundsFlowHttpHandler.parseQuery(
                Map.of(), HistoryFundsFlowQuery.Scope.ADMIN);
        assertThat(query.userId()).isZero();
        assertThat(query.page()).isZero();
        assertThat(query.size()).isEqualTo(20);

        HistoryFundsFlowQuery allOps = HistoryFundsFlowHttpHandler.parseQuery(
                Map.of("op", "ALL"), HistoryFundsFlowQuery.Scope.ADMIN);
        assertThat(allOps.ops()).isEmpty();

        assertThatThrownBy(() -> HistoryFundsFlowHttpHandler.parseQuery(
                Map.of("orderId", "abc"), HistoryFundsFlowQuery.Scope.ADMIN))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("orderId");
        assertThatThrownBy(() -> HistoryFundsFlowHttpHandler.parseQuery(
                Map.of("from", "bad-date"), HistoryFundsFlowQuery.Scope.ADMIN))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("from");
        assertThatThrownBy(() -> HistoryFundsFlowHttpHandler.parseQuery(
                Map.of("op", "BOGUS"), HistoryFundsFlowQuery.Scope.ADMIN))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("invalid op");
    }

    @Test
    void serializesFundsFlowPageAsJson() {
        HistoryFundsFlowPage page = new HistoryFundsFlowPage(
                List.of(
                        new HistoryFundsFlowItem(
                                101L, 101L, "USDT", "FREEZE", 9L, 0L,
                                1_000L, 999_000L, 1_000L, 1_700_000_000_000_000L),
                        new HistoryFundsFlowItem(
                                102L, 101L, "BTC", "SETTLE", 9L, 3L,
                                10L, 10L, 0L, 1_700_000_000_001_000L)),
                0, 20, 2L);

        assertThat(HistoryFundsFlowHttpHandler.toJson(page)).isEqualTo(
                "{\"items\":[{\"eventId\":101,\"userId\":101,\"account\":\"USDT\","
                        + "\"op\":\"FREEZE\",\"orderId\":9,\"tradeId\":0,\"amount\":1000,"
                        + "\"availableAfter\":999000,\"frozenAfter\":1000,"
                        + "\"occurredAtMicros\":1700000000000000},"
                        + "{\"eventId\":102,\"userId\":101,\"account\":\"BTC\","
                        + "\"op\":\"SETTLE\",\"orderId\":9,\"tradeId\":3,\"amount\":10,"
                        + "\"availableAfter\":10,\"frozenAfter\":0,"
                        + "\"occurredAtMicros\":1700000000001000}],"
                        + "\"page\":0,\"size\":20,\"total\":2}");
    }

    @Test
    void servesUserAndAdminFundsFlowEndpointsOverHttp() throws Exception {
        HistoryFundsFlowItem item = new HistoryFundsFlowItem(
                101L, 101L, "USDT", "FREEZE", 9L, 0L,
                1_000L, 999_000L, 1_000L, 1_700_000_000_000_000L);
        AtomicReference<HistoryFundsFlowQuery> captured = new AtomicReference<>();
        HistoryFundsFlowQueryPort port = query -> {
            captured.set(query);
            return new HistoryFundsFlowPage(List.of(item), query.page(), query.size(), 1L);
        };
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/api/history/funds-flow/user",
                new HistoryFundsFlowHttpHandler(port, HistoryFundsFlowQuery.Scope.USER));
        server.createContext("/api/history/funds-flow/admin",
                new HistoryFundsFlowHttpHandler(port, HistoryFundsFlowQuery.Scope.ADMIN));
        server.start();
        try {
            String base = "http://127.0.0.1:" + server.getAddress().getPort();
            HttpClient http = HttpClient.newHttpClient();

            HttpResponse<String> ok = http.send(HttpRequest.newBuilder(
                    URI.create(base + "/api/history/funds-flow/user"
                            + "?userId=101&account=USDT&op=FREEZE"))
                    .GET().build(), HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
            assertThat(ok.statusCode()).isEqualTo(200);
            assertThat(ok.headers().firstValue("Content-Type"))
                    .hasValueSatisfying(value -> assertThat(value).contains("application/json"));
            assertThat(ok.body())
                    .contains("\"eventId\":101")
                    .contains("\"op\":\"FREEZE\"")
                    .contains("\"total\":1");
            assertThat(captured.get().scope()).isEqualTo(HistoryFundsFlowQuery.Scope.USER);
            assertThat(captured.get().userId()).isEqualTo(101L);

            HttpResponse<String> missingUser = http.send(HttpRequest.newBuilder(
                    URI.create(base + "/api/history/funds-flow/user"))
                    .GET().build(), HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
            assertThat(missingUser.statusCode()).isEqualTo(400);
            assertThat(missingUser.body())
                    .contains("\"status\":400")
                    .contains("userId");

            HttpResponse<String> admin = http.send(HttpRequest.newBuilder(
                    URI.create(base + "/api/history/funds-flow/admin?orderId=9&op=SETTLE"))
                    .GET().build(), HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
            assertThat(admin.statusCode()).isEqualTo(200);
            assertThat(captured.get().scope()).isEqualTo(HistoryFundsFlowQuery.Scope.ADMIN);
            assertThat(captured.get().orderId()).isEqualTo(9L);
            assertThat(captured.get().ops()).containsExactly("SETTLE");

            HttpResponse<String> post = http.send(HttpRequest.newBuilder(
                    URI.create(base + "/api/history/funds-flow/admin"))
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
        HistoryFundsFlowQueryPort port = query -> {
            throw new QuestDbException("cannot connect to questdb");
        };
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/api/history/funds-flow/user",
                new HistoryFundsFlowHttpHandler(port, HistoryFundsFlowQuery.Scope.USER));
        server.start();
        try {
            HttpResponse<String> response = HttpClient.newHttpClient().send(
                    HttpRequest.newBuilder(URI.create(
                            "http://127.0.0.1:" + server.getAddress().getPort()
                                    + "/api/history/funds-flow/user?userId=101"))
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
