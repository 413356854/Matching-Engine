package com.exchange.websocket;

import static org.assertj.core.api.Assertions.assertThat;

import com.exchange.common.history.TradeHistoryRecord;
import com.exchange.common.kline.KlineInterval;
import com.exchange.common.kline.KlineSnapshot;
import com.exchange.common.market.OrderBookSnapshot;
import com.exchange.common.market.Side;
import com.exchange.marketdata.trade.RecentTradeCache;
import com.exchange.websocket.config.WebSocketProperties;
import com.exchange.websocket.service.KlineSnapshotCache;
import com.exchange.websocket.service.OrderBookSnapshotCache;
import com.exchange.websocket.service.SymbolDirectory;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.WebSocket;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;

/**
 * 真实 Netty WebSocket 端点测试：订阅 / 首帧 / 200ms 周期推送（测试用 50ms）/ 退订 / 协议错误。
 */
class OrderBookWebSocketServerTest {

    private static final String PATH = "/ws/orderbook";

    private static WebSocketProperties properties(String allowedOrigins) {
        return new WebSocketProperties(0, PATH, 50, 20, 100, allowedOrigins);
    }

    @Test
    void subscribesPushesSnapshotsPeriodicallyAndUnsubscribes() throws Exception {
        SymbolDirectory symbols = SymbolDirectory.fromNames(List.of("BTC-USDT", "ETH-USDT"));
        OrderBookSnapshotCache cache = new OrderBookSnapshotCache();
        RecentTradeCache tradeCache = new RecentTradeCache();
        tradeCache.add(List.of(new TradeHistoryRecord(
                11L, 1, 100L, 2L, 200L, 101L, 102L, Side.BUY.code(),
                1_700_000_000_000_000L)));
        KlineSnapshotCache klineCache = new KlineSnapshotCache(
                List.of(KlineInterval.ONE_MINUTE, KlineInterval.FIVE_MINUTES));
        klineCache.update(new KlineSnapshot(
                1, KlineInterval.ONE_MINUTE, 1_699_999_980_000_000L,
                100L, 102L, 99L, 101L, 5L, 505L, 3L));
        WebSocketProperties properties = properties("*");
        OrderBookWebSocketServer server = new OrderBookWebSocketServer(
                properties, symbols, cache, tradeCache, klineCache);
        int port = server.start();
        WebSocket socket = null;
        try {
            TextListener listener = new TextListener();
            socket = connect(port, listener);
            assertThat(server.path()).isEqualTo(PATH);

            send(socket, "{\"action\":\"subscribe\",\"symbol\":\"btc/usdt\",\"depth\":2}");

            String subscribed = awaitMessage(listener, "\"type\":\"subscribed\"");
            assertThat(subscribed)
                    .contains("\"symbol\":\"BTC-USDT\"", "\"depth\":2");
            String initial = awaitMessage(listener, "\"type\":\"orderbook\"");
            assertThat(initial)
                    .contains("\"type\":\"orderbook\"", "\"symbol\":\"BTC-USDT\"")
                    .contains("\"bids\":[]", "\"asks\":[]")
                    .contains("\"trades\":[{\"tradeId\":11,\"symbol\":\"BTC-USDT\","
                            + "\"price\":100,\"quantity\":2,\"amount\":200,"
                            + "\"takerSide\":\"BUY\","
                            + "\"executedAt\":\"2023-11-14T22:13:20Z\"}]")
                    .contains("\"klines\":[{\"symbol\":\"BTC-USDT\",\"interval\":\"1m\","
                            + "\"bucketStart\":\"2023-11-14T22:13:00Z\"")
                    .contains("\"closePrice\":101");
            assertThat(server.registry().subscriberCount()).isEqualTo(1);

            // 写入最新盘口后，下一个 50ms 周期推送应带上截断到 depth=2 的买卖梯。
            OrderBookSnapshot snapshot = new OrderBookSnapshot(
                    1, 7L, 1_700_000_000_000_000L,
                    List.of(
                            new OrderBookSnapshot.Level(100L, 25L, 2),
                            new OrderBookSnapshot.Level(99L, 10L, 1),
                            new OrderBookSnapshot.Level(98L, 5L, 1)),
                    List.of(
                            new OrderBookSnapshot.Level(101L, 30L, 3),
                            new OrderBookSnapshot.Level(102L, 5L, 1)));
            cache.update(snapshot);
            String pushed = awaitMessage(listener, "\"version\":7");
            assertThat(pushed)
                    .contains("\"type\":\"orderbook\"", "\"bestBid\":100", "\"bestAsk\":101")
                    .contains("\"bids\":[{\"price\":100,\"quantity\":25,\"orderCount\":2},"
                            + "{\"price\":99,\"quantity\":10,\"orderCount\":1}]")
                    .contains("\"asks\":[{\"price\":101,\"quantity\":30,\"orderCount\":3},"
                            + "{\"price\":102,\"quantity\":5,\"orderCount\":1}]")
                    .doesNotContain("98");
            assertThat(server.pushService().pushRounds()).isGreaterThan(0L);
            assertThat(server.pushService().framesSent()).isGreaterThanOrEqualTo(2L);

            // 退订后不再推送新盘口。
            send(socket, "{\"action\":\"unsubscribe\"}");
            awaitMessage(listener, "\"type\":\"unsubscribed\"");
            assertThat(server.registry().subscriberCount()).isZero();
            listener.drain();
            cache.update(new OrderBookSnapshot(
                    1, 8L, 1_700_000_001_000_000L,
                    List.of(new OrderBookSnapshot.Level(100L, 1L, 1)),
                    List.of()));
            assertThat(listener.poll(250, TimeUnit.MILLISECONDS)).isNull();
        } finally {
            if (socket != null) {
                socket.abort();
            }
            server.close();
        }
    }

    @Test
    void returnsProtocolErrorsWithoutDroppingConnection() throws Exception {
        SymbolDirectory symbols = SymbolDirectory.fromNames(List.of("BTC-USDT"));
        OrderBookSnapshotCache cache = new OrderBookSnapshotCache();
        OrderBookWebSocketServer server =
                new OrderBookWebSocketServer(properties("*"), symbols, cache);
        int port = server.start();
        WebSocket socket = null;
        try {
            TextListener listener = new TextListener();
            socket = connect(port, listener);

            send(socket, "{not-json");
            assertThat(awaitMessage(listener, "\"type\":\"error\""))
                    .contains("\"reason\":\"MESSAGE_INVALID\"");

            send(socket, "{\"action\":\"unknown\"}");
            assertThat(awaitMessage(listener, "\"type\":\"error\""))
                    .contains("\"reason\":\"ACTION_INVALID\"");

            send(socket, "{\"action\":\"subscribe\",\"symbol\":\"NOPE\"}");
            assertThat(awaitMessage(listener, "\"type\":\"error\""))
                    .contains("\"reason\":\"SYMBOL_INVALID\"");

            send(socket, "{\"action\":\"subscribe\",\"symbol\":\"BTC-USDT\",\"depth\":0}");
            assertThat(awaitMessage(listener, "\"type\":\"error\""))
                    .contains("\"reason\":\"DEPTH_INVALID\"");

            // 错误指令不破坏连接：随后发送正常订阅仍可收到回执与首帧。
            send(socket, "{\"action\":\"subscribe\",\"symbol\":\"BTC-USDT\"}");
            assertThat(awaitMessage(listener, "\"type\":\"subscribed\""))
                    .contains("\"depth\":20");
            assertThat(awaitMessage(listener, "\"type\":\"orderbook\""))
                    .contains("\"type\":\"orderbook\"");
        } finally {
            if (socket != null) {
                socket.abort();
            }
            server.close();
        }
    }

    @Test
    void originAllowListMatchesExactAndWildcardPatterns() {
        assertThat(OrderBookWebSocketServer.originAllowed("*", "http://localhost:5173")).isTrue();
        assertThat(OrderBookWebSocketServer.originAllowed(
                "https://exchange.example.com,http://localhost:5173",
                "http://localhost:5173")).isTrue();
        assertThat(OrderBookWebSocketServer.originAllowed(
                "https://exchange.example.com,http://localhost:5173",
                "http://evil.example.com")).isFalse();
        assertThat(OrderBookWebSocketServer.originAllowed(
                "https://*.example.com", "https://trade.example.com")).isTrue();
        assertThat(OrderBookWebSocketServer.originAllowed(
                "https://*.example.com", "https://trade.example.net")).isFalse();
        assertThat(OrderBookWebSocketServer.originAllowed(
                "https://exchange.example.com", null)).isFalse();
    }

    private static WebSocket connect(int port, TextListener listener) throws Exception {
        return HttpClient.newHttpClient()
                .newWebSocketBuilder()
                .connectTimeout(Duration.ofSeconds(5))
                .buildAsync(URI.create("ws://127.0.0.1:" + port + PATH), listener)
                .get(5, TimeUnit.SECONDS);
    }

    private static void send(WebSocket socket, String text) throws Exception {
        socket.sendText(text, true).get(5, TimeUnit.SECONDS);
    }

    /** 依次读取消息直到找到包含 {@code expectedFragment} 的一条（丢弃之前不匹配的周期推送）。 */
    private static String awaitMessage(TextListener listener, String expectedFragment)
            throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (System.nanoTime() < deadline) {
            String message = listener.poll(200, TimeUnit.MILLISECONDS);
            if (message != null && message.contains(expectedFragment)) {
                return message;
            }
        }
        throw new AssertionError("timeout waiting for websocket message: " + expectedFragment);
    }

    private static final class TextListener implements WebSocket.Listener {

        private final BlockingQueue<String> messages = new LinkedBlockingQueue<>();
        private final StringBuilder partial = new StringBuilder();

        @Override
        public void onOpen(WebSocket webSocket) {
            webSocket.request(1);
        }

        @Override
        public CompletionStage<?> onText(
                WebSocket webSocket, CharSequence data, boolean last) {
            partial.append(data);
            if (last) {
                messages.add(partial.toString());
                partial.setLength(0);
            }
            webSocket.request(1);
            return null;
        }

        @Override
        public CompletionStage<?> onClose(
                WebSocket webSocket, int statusCode, String reason) {
            return null;
        }

        @Override
        public void onError(WebSocket webSocket, Throwable error) {
            messages.add("{\"type\":\"transport-error\",\"error\":\"" + error + "\"}");
        }

        String poll(long timeout, TimeUnit unit) throws InterruptedException {
            return messages.poll(timeout, unit);
        }

        void drain() {
            messages.clear();
        }
    }
}
