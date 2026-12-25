package com.exchange.history;

import static org.assertj.core.api.Assertions.assertThat;

import com.exchange.common.history.HistoryEvent;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;

class QuestDbIlpSinkTest {

    private static QuestDbConfig config(int ilpPort) {
        return new QuestDbConfig("127.0.0.1", 19000, 18812, ilpPort, "admin", "quest", "qdb_matching_flash",
                true, 1_024, 1, 50, 1_000, 200,
                Map.of(1, "BTCUSDT"), Map.of(0, "BTC", 1, "USDT"), false);
    }

    @Test
    void tradeIsEncodedAndSentOverIlp() throws Exception {
        try (ServerSocket server = new ServerSocket(0)) {
            AtomicReference<String> received = new AtomicReference<>("");
            Thread reader = new Thread(() -> {
                try (Socket socket = server.accept()) {
                    ByteArrayOutputStream buffer = new ByteArrayOutputStream();
                    socket.getInputStream().transferTo(buffer);
                    received.set(buffer.toString(StandardCharsets.UTF_8));
                } catch (IOException ignored) {
                    // 断言会因空内容失败
                }
            });
            reader.setDaemon(true);
            reader.start();

            QuestDbIlpSink sink = new QuestDbIlpSink(config(server.getLocalPort()));
            HistoryEvent trade = new HistoryEvent();
            trade.kind = HistoryEvent.TRADE;
            trade.tradeId = 11L;
            trade.symbolId = 1;
            trade.price = 100L;
            trade.quantity = 2L;
            trade.amount = 200L;
            trade.takerOrderId = 7L;
            trade.makerOrderId = 8L;
            trade.takerSide = (byte) 0;
            trade.tsMicros = 1_700_000_000_000_000L;
            sink.onBatch(List.of(trade));
            sink.flush();
            sink.close();
            reader.join(5_000L);

            assertThat(received.get()).contains(
                    "mf_trade,symbol=BTCUSDT,taker_side=BUY trade_id=11i,price=100i,quantity=2i,"
                            + "amount=200i,taker_order_id=7i,maker_order_id=8i 1700000000000000000");
            assertThat(sink.stats().sent()).isEqualTo(1L);
            assertThat(sink.stats().dropped()).isZero();
        }
    }

    @Test
    void disabledConfigYieldsNoopSink() {
        QuestDbConfig disabled = new QuestDbConfig("127.0.0.1", 19000, 18812, 19009, "admin",
                "quest", "qdb_matching_flash", false, 1_024, 1, 50, 1_000, 200, Map.of(), Map.of(), false);
        assertThat(QuestDbIlpSink.create(disabled)).isSameAs(com.exchange.common.history.HistorySink.NOOP);
    }

    @Test
    void ordersAndRejectsShareOneBatchAndAreBothDelivered() throws Exception {
        try (ServerSocket server = new ServerSocket(0)) {
            AtomicReference<String> received = new AtomicReference<>("");
            Thread reader = new Thread(() -> {
                try (Socket socket = server.accept()) {
                    ByteArrayOutputStream buffer = new ByteArrayOutputStream();
                    socket.getInputStream().transferTo(buffer);
                    received.set(buffer.toString(StandardCharsets.UTF_8));
                } catch (IOException ignored) {
                    // 忽略
                }
            });
            reader.setDaemon(true);
            reader.start();

            QuestDbIlpSink sink = new QuestDbIlpSink(config(server.getLocalPort()));
            long now = 1_700_000_000_000_000L;
            sink.onOrder(1L, 101L, 1, (byte) 0, (byte) 0, 100L, 10L, 0L, 10L, now, now);
            sink.onReject(2L, 101L, 1, (byte) 0, (byte) 3, 100L, 1L, now);
            sink.flush();
            sink.close();
            reader.join(5_000L);

            assertThat(received.get())
                    .contains("mf_order,")
                    .contains("mf_reject,")
                    .contains("status=NEW")
                    .contains("reason=INSUFFICIENT_FUNDS");
            assertThat(sink.stats().sent()).isEqualTo(2L);
        }
    }
}
