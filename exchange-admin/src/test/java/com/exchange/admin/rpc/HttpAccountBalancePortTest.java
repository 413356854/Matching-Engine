package com.exchange.admin.rpc;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;

class HttpAccountBalancePortTest {

    private static final String BODY = """
            {"success":true,"reason":null,"userId":101,"balances":[
              {"userId":101,"currency":"BTC","available":0,"frozen":0,"seq":0},
              {"userId":101,"currency":"USDT","available":1000000,"frozen":250000,"seq":0},
              {"userId":101,"currency":"ETH","available":7,"frozen":3,"seq":0}
            ]}
            """;

    @Test
    void parsesBalanceEntries() {
        List<AccountBalancePort.Balance> balances = HttpAccountBalancePort.parseBalances(BODY);
        assertThat(balances).containsExactly(
                new AccountBalancePort.Balance("BTC", 0L, 0L),
                new AccountBalancePort.Balance("USDT", 1_000_000L, 250_000L),
                new AccountBalancePort.Balance("ETH", 7L, 3L));
        assertThat(HttpAccountBalancePort.parseBalances("{\"balances\":[]}")).isEmpty();
        assertThat(HttpAccountBalancePort.parseBalances(null)).isEmpty();
    }

    @Test
    void queriesAccountServiceBalancesEndpoint() throws Exception {
        AtomicReference<String> query = new AtomicReference<>();
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/api/account/balances", exchange -> {
            query.set(exchange.getRequestURI().getRawQuery());
            byte[] bytes = BODY.getBytes(StandardCharsets.UTF_8);
            exchange.getResponseHeaders().set("Content-Type", "application/json; charset=utf-8");
            exchange.sendResponseHeaders(200, bytes.length);
            try (OutputStream out = exchange.getResponseBody()) {
                out.write(bytes);
            }
        });
        server.start();
        try {
            String base = "http://127.0.0.1:" + server.getAddress().getPort() + "/";
            HttpAccountBalancePort port = new HttpAccountBalancePort(true, base, 1_000L);
            List<AccountBalancePort.Balance> balances = port.balances(101L);
            assertThat(query.get()).isEqualTo("userId=101");
            assertThat(balances).extracting(AccountBalancePort.Balance::currency)
                    .containsExactly("BTC", "USDT", "ETH");
            assertThat(balances.get(1).available()).isEqualTo(1_000_000L);
            assertThat(balances.get(1).frozen()).isEqualTo(250_000L);
        } finally {
            server.stop(0);
        }
    }

    @Test
    void rejectsDisabledAndUnreachableAccountService() throws Exception {
        HttpAccountBalancePort disabled =
                new HttpAccountBalancePort(false, "http://127.0.0.1:9103", 500L);
        assertThatThrownBy(() -> disabled.balances(101L))
                .isInstanceOf(AccountBalanceUnavailableException.class)
                .hasMessageContaining("已关闭");

        HttpAccountBalancePort unreachable = new HttpAccountBalancePort(
                true, "http://127.0.0.1:" + unusedPort(), 500L);
        assertThatThrownBy(() -> unreachable.balances(101L))
                .isInstanceOf(AccountBalanceUnavailableException.class)
                .hasMessageContaining("账户服务不可达");
    }

    @Test
    void rejectsErrorResponses() throws Exception {
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/api/account/balances", exchange -> {
            byte[] bytes = "{\"success\":false,\"reason\":\"USER_ID_INVALID\"}"
                    .getBytes(StandardCharsets.UTF_8);
            exchange.sendResponseHeaders(400, bytes.length);
            try (OutputStream out = exchange.getResponseBody()) {
                out.write(bytes);
            }
        });
        server.start();
        try {
            String base = "http://127.0.0.1:" + server.getAddress().getPort();
            HttpAccountBalancePort port = new HttpAccountBalancePort(true, base, 1_000L);
            assertThatThrownBy(() -> port.balances(101L))
                    .isInstanceOf(AccountBalanceUnavailableException.class)
                    .hasMessageContaining("HTTP 400");
        } finally {
            server.stop(0);
        }
    }

    private static int unusedPort() throws IOException {
        try (ServerSocket socket = new ServerSocket(0)) {
            return socket.getLocalPort();
        }
    }
}
