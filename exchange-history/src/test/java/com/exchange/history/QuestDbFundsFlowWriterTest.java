package com.exchange.history;

import static org.assertj.core.api.Assertions.assertThat;

import com.exchange.common.history.FundsFlowRecord;
import com.exchange.common.history.FundsOp;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;

class QuestDbFundsFlowWriterTest {

    @Test
    void writesFundsFlowAsIlpBatchToMfFundsFlow() throws Exception {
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
            try (QuestDbFundsFlowWriter writer = new QuestDbFundsFlowWriter(config)) {
                writer.write(List.of(new FundsFlowRecord(
                        5L, 101L, 1, FundsOp.FREEZE, 9L, 0L,
                        1_000L, 999_000L, 1_000L, 1_700_000_000_000_000L),
                        new FundsFlowRecord(
                        6L, 101L, 0, FundsOp.SETTLE, 9L, 3L,
                        10L, 10L, 0L, 1_700_000_000_001_000L)));
            }
            reader.join(5_000L);

            assertThat(received.get()).isEqualTo(
                    "mf_funds_flow,account=USDT,op=FREEZE event_id=5i,user_id=101i,"
                            + "order_id=9i,trade_id=0i,amount=1000i,available_after=999000i,"
                            + "frozen_after=1000i 1700000000000000000\n"
                            + "mf_funds_flow,account=BTC,op=SETTLE event_id=6i,user_id=101i,"
                            + "order_id=9i,trade_id=3i,amount=10i,available_after=10i,"
                            + "frozen_after=0i 1700000000001000000\n");
        }
    }
}
