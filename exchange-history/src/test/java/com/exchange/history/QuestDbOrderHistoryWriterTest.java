package com.exchange.history;

import static org.assertj.core.api.Assertions.assertThat;

import com.exchange.common.history.OrderHistoryRecord;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;

class QuestDbOrderHistoryWriterTest {

    @Test
    void writesFinishedOrderHistoryAsIlpBatch() throws Exception {
        try (ServerSocket server = new ServerSocket(0)) {
            AtomicReference<String> received = new AtomicReference<>("");
            Thread reader = new Thread(() -> {
                try (Socket socket = server.accept()) {
                    ByteArrayOutputStream buffer = new ByteArrayOutputStream();
                    socket.getInputStream().transferTo(buffer);
                    received.set(buffer.toString(StandardCharsets.UTF_8));
                } catch (IOException ignored) {
                    // the assertion below fails on empty content
                }
            });
            reader.setDaemon(true);
            reader.start();
            QuestDbConfig config = new QuestDbConfig(
                    "127.0.0.1", 19000, 18812, server.getLocalPort(),
                    "admin", "quest", "qdb_matching_flash",
                    true, 1_024, 1, 50, 1_000, 200,
                    Map.of(1, "BTCUSDT"), Map.of(0, "BTC", 1, "USDT"), false);
            try (QuestDbOrderHistoryWriter writer = new QuestDbOrderHistoryWriter(config)) {
                writer.write(List.of(new OrderHistoryRecord(
                        42L, 101L, 1, (byte) 1, (byte) 3,
                        99L, 10L, 4L, 6L,
                        1_700_000_000_000_000L, 1_700_000_000_005_000L)));
            }
            reader.join(5_000L);

            assertThat(received.get()).isEqualTo(
                    "order_history,symbol=BTCUSDT,side=SELL,status=CANCELED "
                            + "order_id=42i,user_id=101i,price=99i,quantity=10i,"
                            + "filled_quantity=4i,remaining_quantity=6i,"
                            + "updated_at=1700000000005000t 1700000000000000000\n");
        }
    }
}
