package com.exchange.websocket;

import static org.assertj.core.api.Assertions.assertThat;

import com.exchange.common.market.OrderStatus;
import com.exchange.common.market.RejectReason;
import com.exchange.common.notify.OrderNotificationRecord;
import com.exchange.common.time.HighResClock;
import com.exchange.websocket.config.WebSocketProperties;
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
 * WebSocket 委托通知：用户订阅后收到 {@code orderNotification}，未订阅用户直接丢弃；
 * 退订/断连清理订阅。
 */
class OrderNotificationWebSocketTest {

    private static final String PATH = "/ws/orderbook";

    @Test
    void notifiesSubscribedUserAndDiscardsUnsubscribedUser() throws Exception {
        SymbolDirectory symbols = SymbolDirectory.fromNames(List.of("BTC-USDT", "ETH-USDT"));
        OrderBookWebSocketServer server = new OrderBookWebSocketServer(
                new WebSocketProperties(0, PATH, 50, 20, 100, "*"),
                symbols,
                new OrderBookSnapshotCache());
        int port = server.start();
        WebSocket socket = null;
        try {
            TextListener listener = new TextListener();
            socket = connect(port, listener);

            // 缺少 / 非法 userId 返回协议错误且不断开连接。
            send(socket, "{\"action\":\"subscribeUser\"}");
            assertThat(awaitMessage(listener, "\"type\":\"error\""))
                    .contains("\"reason\":\"USER_REQUIRED\"");
            send(socket, "{\"action\":\"subscribeUser\",\"userId\":0}");
            assertThat(awaitMessage(listener, "\"type\":\"error\""))
                    .contains("\"reason\":\"USER_INVALID\"");

            send(socket, "{\"action\":\"subscribeUser\",\"userId\":7}");
            assertThat(awaitMessage(listener, "\"type\":\"userSubscribed\""))
                    .contains("\"userId\":7");
            assertThat(server.registry().orderSubscriberCount()).isEqualTo(1);

            long nowNanos = HighResClock.monotonicNanos();
            long submittedNanos = nowNanos - 2_000_000L;
            long submittedMicros = HighResClock.epochMicrosOf(submittedNanos);
            long updatedMicros = HighResClock.epochMicrosOf(nowNanos - 1_000_000L);
            OrderNotificationRecord filled = new OrderNotificationRecord(
                    900L, 7L, 1, OrderStatus.FILLED.code(), RejectReason.NONE.code(),
                    10L, 10L, 1_000L,
                    submittedMicros, submittedNanos, updatedMicros, "client-filled-900");
            server.onOrderNotification(1, 42L, filled);

            String notification = awaitMessage(listener, "\"type\":\"orderNotification\"");
            assertThat(notification)
                    .contains("\"type\":\"orderNotification\"")
                    .contains("\"orderId\":900")
                    .contains("\"clientOrderId\":\"client-filled-900\"")
                    .contains("\"symbol\":\"BTC-USDT\"")
                    .contains("\"status\":\"FILLED\"")
                    .contains("\"quantity\":10")
                    .contains("\"filledQuantity\":10")
                    .contains("\"filledAmount\":1000")
                    .doesNotContain("\"avgPrice\"")
                    .contains("\"submittedAtMicros\":" + submittedMicros)
                    .contains("\"updatedAtMicros\":" + updatedMicros)
                    .contains("\"notifiedAtMicros\":")
                    .contains("\"latencyMicros\":")
                    .contains("\"updateLatencyMicros\":1000")
                    .contains("\"notifyLatencyMicros\":")
                    .doesNotContain("\"reason\"");
            assertThat(server.orderNotificationPushService().receivedCount()).isEqualTo(1L);
            assertThat(server.orderNotificationPushService().notifiedCount()).isEqualTo(1L);
            assertThat(server.orderNotificationPushService().framesSent()).isEqualTo(1L);
            assertThat(server.orderNotificationPushService().lastLatencyMicros())
                    .isGreaterThanOrEqualTo(2_000L);
            assertThat(server.orderNotificationPushService().maxLatencyMicros())
                    .isEqualTo(server.orderNotificationPushService().lastLatencyMicros());

            // 没有订阅 userId=8 的连接：直接丢弃，不推送。
            listener.drain();
            OrderNotificationRecord otherUser = new OrderNotificationRecord(
                    901L, 8L, 1, OrderStatus.NEW.code(), RejectReason.NONE.code(),
                    3L, 0L, 0L,
                    1_700_000_000_000_000L, 0L, 1_700_000_000_100_000L);
            server.onOrderNotification(1, 43L, otherUser);
            assertThat(listener.poll(250, TimeUnit.MILLISECONDS)).isNull();
            assertThat(server.orderNotificationPushService().receivedCount()).isEqualTo(2L);
            assertThat(server.orderNotificationPushService().notifiedCount()).isEqualTo(1L);
            assertThat(server.orderNotificationPushService().discardedCount()).isEqualTo(1L);

            // 下单失败通知携带失败原因；旧式无单调时间戳时回退到 epoch 微秒差值。
            OrderNotificationRecord rejected = new OrderNotificationRecord(
                    902L, 7L, 2, OrderStatus.REJECTED.code(),
                    RejectReason.INSUFFICIENT_FUNDS.code(),
                    5L, 0L, 0L,
                    1_700_000_000_150_000L, 0L, 1_700_000_000_200_000L, "client-rej-902");
            server.onOrderNotification(1, 44L, rejected);
            String rejectedJson = awaitMessage(listener, "\"orderId\":902");
            assertThat(rejectedJson)
                    .contains("\"type\":\"orderNotification\"")
                    .contains("\"clientOrderId\":\"client-rej-902\"")
                    .contains("\"symbol\":\"ETH-USDT\"")
                    .contains("\"status\":\"REJECTED\"")
                    .contains("\"reason\":\"INSUFFICIENT_FUNDS\"")
                    .contains("\"quantity\":5")
                    .contains("\"filledQuantity\":0")
                    .contains("\"updateLatencyMicros\":50000");

            // 退订后不再推送。
            send(socket, "{\"action\":\"unsubscribeUser\"}");
            assertThat(awaitMessage(listener, "\"type\":\"userUnsubscribed\""))
                    .contains("\"type\":\"userUnsubscribed\"");
            assertThat(server.registry().orderSubscriberCount()).isZero();
            listener.drain();
            server.onOrderNotification(1, 45L, filled);
            assertThat(listener.poll(250, TimeUnit.MILLISECONDS)).isNull();
            assertThat(server.orderNotificationPushService().discardedCount()).isEqualTo(2L);

            // 重新订阅后断开连接，注册表清理用户订阅。
            send(socket, "{\"action\":\"subscribeUser\",\"userId\":7}");
            awaitMessage(listener, "\"type\":\"userSubscribed\"");
            assertThat(server.registry().orderSubscriberCount()).isEqualTo(1);
            socket.abort();
            socket = null;
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
            while (server.registry().orderSubscriberCount() != 0
                    && System.nanoTime() < deadline) {
                Thread.sleep(10L);
            }
            assertThat(server.registry().orderSubscriberCount()).isZero();
        } finally {
            if (socket != null) {
                socket.abort();
            }
            server.close();
        }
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
        private final StringBuilder buffer = new StringBuilder();

        @Override
        public CompletionStage<?> onText(WebSocket webSocket, CharSequence data, boolean last) {
            buffer.append(data);
            if (last) {
                messages.add(buffer.toString());
                buffer.setLength(0);
            }
            webSocket.request(1);
            return null;
        }

        String poll(long timeout, TimeUnit unit) throws InterruptedException {
            return messages.poll(timeout, unit);
        }

        void drain() {
            messages.clear();
        }
    }
}
