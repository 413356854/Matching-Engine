package com.exchange.admin.rpc;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.exchange.admin.web.AdminDtos.HistoryFundsFlowView;
import com.exchange.admin.web.AdminDtos.HistoryOrderView;
import com.exchange.admin.web.AdminDtos.HistoryTradeView;
import com.exchange.admin.web.AdminDtos.PageResponse;
import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;

class HttpHistoryQueryPortTest {

    private static final String ORDER_BODY = """
            {"items":[{
              "orderId":42,"userId":101,"symbol":"BTCUSDT","side":"SELL","status":"CANCELED",
              "price":99,"quantity":10,"filledQuantity":4,"remainingQuantity":6,
              "createdAtMicros":1700000000000000,"updatedAtMicros":1700000000005000
            }],"page":1,"size":10,"total":11}
            """;

    private static final String TRADE_BODY = """
            {"items":[{
              "tradeId":800001,"symbol":"BTCUSDT","takerSide":"BUY",
              "price":100,"quantity":2,"amount":200,
              "takerOrderId":700003,"makerOrderId":700002,"executedAtMicros":1577836810000000,
              "role":"TAKER","userSide":"BUY","userOrderId":700003
            },{
              "tradeId":800002,"symbol":"ETHUSDT","takerSide":"SELL",
              "price":50,"quantity":1,"amount":50,
              "takerOrderId":700005,"makerOrderId":700004,"executedAtMicros":1577836815000000,
              "role":null,"userSide":null,"userOrderId":null
            }],"page":0,"size":20,"total":2}
            """;

    private static final String FUNDS_BODY = """
            {"items":[{
              "eventId":101,"userId":101,"account":"USDT","op":"FREEZE",
              "orderId":9,"tradeId":0,"amount":1000,
              "availableAfter":999000,"frozenAfter":1000,
              "occurredAtMicros":1700000000000000
            }],"page":0,"size":20,"total":1}
            """;

    @Test
    void queriesOrdersAdminEndpointAndParsesPage() throws Exception {
        AtomicReference<String> path = new AtomicReference<>();
        AtomicReference<String> query = new AtomicReference<>();
        HttpServer server = startServer(ORDER_BODY, path, query, 200);
        try {
            HttpHistoryQueryPort port = new HttpHistoryQueryPort(true, base(server) + "/", 1_000L);
            PageResponse<HistoryOrderView> page = port.orders(new HistoryQueryPort.OrderCriteria(
                    101L, "BTC-USDT", "FILLED,CANCELED", 42L,
                    "2026-12-20T00:00:00Z", "2026-12-21T00:00:00Z", 1, 10));
            assertThat(path.get()).isEqualTo("/api/history/orders/admin");
            assertThat(query.get()).isEqualTo(
                    "userId=101&symbol=BTC-USDT&status=FILLED%2CCANCELED&orderId=42"
                            + "&from=2026-12-20T00%3A00%3A00Z&to=2026-12-21T00%3A00%3A00Z"
                            + "&page=1&size=10");
            assertThat(page.page()).isEqualTo(1);
            assertThat(page.size()).isEqualTo(10);
            assertThat(page.total()).isEqualTo(11L);
            HistoryOrderView item = page.items().get(0);
            assertThat(item.orderId()).isEqualTo(42L);
            assertThat(item.userId()).isEqualTo(101L);
            assertThat(item.symbol()).isEqualTo("BTCUSDT");
            assertThat(item.side()).isEqualTo("SELL");
            assertThat(item.status()).isEqualTo("CANCELED");
            assertThat(item.price()).isEqualTo(99L);
            assertThat(item.quantity()).isEqualTo(10L);
            assertThat(item.filledQuantity()).isEqualTo(4L);
            assertThat(item.remainingQuantity()).isEqualTo(6L);
            assertThat(item.createdAtMicros()).isEqualTo(1_700_000_000_000_000L);
            assertThat(item.updatedAtMicros()).isEqualTo(1_700_000_000_005_000L);
        } finally {
            server.stop(0);
        }
    }

    @Test
    void queriesTradesAdminEndpointWithNullableUserFields() throws Exception {
        AtomicReference<String> path = new AtomicReference<>();
        AtomicReference<String> query = new AtomicReference<>();
        HttpServer server = startServer(TRADE_BODY, path, query, 200);
        try {
            HttpHistoryQueryPort port = new HttpHistoryQueryPort(true, base(server), 1_000L);
            PageResponse<HistoryTradeView> page = port.trades(new HistoryQueryPort.TradeCriteria(
                    101L, null, 700003L, 800001L, null, null, 0, 20));
            assertThat(path.get()).isEqualTo("/api/history/trades/admin");
            assertThat(query.get()).isEqualTo(
                    "userId=101&orderId=700003&tradeId=800001&page=0&size=20");
            assertThat(page.total()).isEqualTo(2L);
            HistoryTradeView first = page.items().get(0);
            assertThat(first.tradeId()).isEqualTo(800_001L);
            assertThat(first.takerSide()).isEqualTo("BUY");
            assertThat(first.amount()).isEqualTo(200L);
            assertThat(first.takerOrderId()).isEqualTo(700_003L);
            assertThat(first.makerOrderId()).isEqualTo(700_002L);
            assertThat(first.role()).isEqualTo("TAKER");
            assertThat(first.userSide()).isEqualTo("BUY");
            assertThat(first.userOrderId()).isEqualTo(700_003L);
            assertThat(first.executedAtMicros()).isEqualTo(1_577_836_810_000_000L);

            HistoryTradeView second = page.items().get(1);
            assertThat(second.role()).isNull();
            assertThat(second.userSide()).isNull();
            assertThat(second.userOrderId()).isNull();
        } finally {
            server.stop(0);
        }
    }

    @Test
    void queriesFundsFlowAdminEndpointAndEncodesParams() throws Exception {
        AtomicReference<String> path = new AtomicReference<>();
        AtomicReference<String> query = new AtomicReference<>();
        HttpServer server = startServer(FUNDS_BODY, path, query, 200);
        try {
            HttpHistoryQueryPort port = new HttpHistoryQueryPort(true, base(server), 1_000L);
            PageResponse<HistoryFundsFlowView> page = port.fundsFlow(
                    new HistoryQueryPort.FundsFlowCriteria(
                            101L, "USDT", "FREEZE,SETTLE", 9L, 800_001L,
                            "2026-12-20", null, 0, 20));
            assertThat(path.get()).isEqualTo("/api/history/funds-flow/admin");
            assertThat(query.get()).isEqualTo(
                    "userId=101&account=USDT&op=FREEZE%2CSETTLE&orderId=9&tradeId=800001"
                            + "&from=2026-12-20&page=0&size=20");
            HistoryFundsFlowView item = page.items().get(0);
            assertThat(item.eventId()).isEqualTo(101L);
            assertThat(item.account()).isEqualTo("USDT");
            assertThat(item.op()).isEqualTo("FREEZE");
            assertThat(item.orderId()).isEqualTo(9L);
            assertThat(item.tradeId()).isZero();
            assertThat(item.amount()).isEqualTo(1_000L);
            assertThat(item.availableAfter()).isEqualTo(999_000L);
            assertThat(item.frozenAfter()).isEqualTo(1_000L);
            assertThat(item.occurredAtMicros()).isEqualTo(1_700_000_000_000_000L);
        } finally {
            server.stop(0);
        }
    }

    @Test
    void mapsHistoryBadRequestToIllegalArgument() throws Exception {
        HttpServer server = startServer(
                "{\"status\":400,\"error\":\"Bad Request\",\"message\":\"invalid status: BOGUS\"}",
                new AtomicReference<>(), new AtomicReference<>(), 400);
        try {
            HttpHistoryQueryPort port = new HttpHistoryQueryPort(true, base(server), 1_000L);
            assertThatThrownBy(() -> port.orders(new HistoryQueryPort.OrderCriteria(
                    null, null, "BOGUS", null, null, null, 0, 20)))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("invalid status: BOGUS");
        } finally {
            server.stop(0);
        }
    }

    @Test
    void mapsUnavailableAndDisabledToUnavailableException() throws Exception {
        HttpServer server = startServer(
                "{\"status\":503,\"error\":\"Service Unavailable\",\"message\":\"questdb down\"}",
                new AtomicReference<>(), new AtomicReference<>(), 503);
        try {
            HttpHistoryQueryPort port = new HttpHistoryQueryPort(true, base(server), 1_000L);
            assertThatThrownBy(() -> port.trades(new HistoryQueryPort.TradeCriteria(
                    null, null, null, null, null, null, 0, 20)))
                    .isInstanceOf(HistoryQueryUnavailableException.class)
                    .hasMessageContaining("HTTP 503")
                    .hasMessageContaining("questdb down");
        } finally {
            server.stop(0);
        }

        HttpHistoryQueryPort disabled =
                new HttpHistoryQueryPort(false, "http://127.0.0.1:9106", 500L);
        assertThatThrownBy(() -> disabled.fundsFlow(new HistoryQueryPort.FundsFlowCriteria(
                null, null, null, null, null, null, null, 0, 20)))
                .isInstanceOf(HistoryQueryUnavailableException.class)
                .hasMessageContaining("已关闭");

        HttpHistoryQueryPort unreachable = new HttpHistoryQueryPort(
                true, "http://127.0.0.1:" + unusedPort(), 500L);
        assertThatThrownBy(() -> unreachable.orders(new HistoryQueryPort.OrderCriteria(
                null, null, null, null, null, null, 0, 20)))
                .isInstanceOf(HistoryQueryUnavailableException.class)
                .hasMessageContaining("历史查询服务不可达");
    }

    private static HttpServer startServer(
            String body,
            AtomicReference<String> path,
            AtomicReference<String> query,
            int status) throws IOException {
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/api/history/", exchange -> {
            path.set(exchange.getRequestURI().getPath());
            query.set(exchange.getRequestURI().getRawQuery());
            byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
            exchange.getResponseHeaders().set("Content-Type", "application/json; charset=utf-8");
            exchange.sendResponseHeaders(status, bytes.length);
            try (OutputStream out = exchange.getResponseBody()) {
                out.write(bytes);
            }
        });
        server.start();
        return server;
    }

    private static String base(HttpServer server) {
        return "http://127.0.0.1:" + server.getAddress().getPort();
    }

    private static int unusedPort() throws IOException {
        try (ServerSocket socket = new ServerSocket(0)) {
            return socket.getLocalPort();
        }
    }
}
