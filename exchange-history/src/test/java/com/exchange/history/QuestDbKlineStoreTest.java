package com.exchange.history;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.exchange.common.kline.Kline;
import com.exchange.common.kline.KlineAnchor;
import com.exchange.common.kline.KlineInterval;
import com.exchange.common.kline.KlineStoreException;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;

class QuestDbKlineStoreTest {

    private static final long TS = 1_700_000_000_000_000L;

    private static QuestDbConfig config(int ilpPort, int pgPort) {
        return new QuestDbConfig(
                "127.0.0.1", 19000, pgPort, ilpPort,
                "admin", "quest", "qdb_matching_flash",
                true, 1_024, 1, 50, 500, 200,
                Map.of(1, "BTCUSDT"), Map.of(0, "BTC", 1, "USDT"), false);
    }

    @Test
    void writesKlineAndAnchorIlpBatches() throws Exception {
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
            try (QuestDbKlineStore store =
                         new QuestDbKlineStore(config(server.getLocalPort(), 18812))) {
                store.insertKlines(List.of(new Kline(
                        1, "BTCUSDT", KlineInterval.ONE_MINUTE, TS,
                        100L, 102L, 99L, 101L, 10L, 1_009L, 4L, 1, 123L)));
                store.upsertAnchors(List.of(
                        new KlineAnchor(1, "BTCUSDT", KlineInterval.ONE_MINUTE, TS)));
                assertThat(store.writtenKlines()).isEqualTo(1L);
                assertThat(store.writtenAnchors()).isEqualTo(1L);
            }
            reader.join(5_000L);

            String[] lines = received.get().split("\n");
            assertThat(lines).hasSize(2);
            assertThat(lines[0])
                    .startsWith("mf_kline,symbol=BTCUSDT,bar_interval=1m ")
                    .contains("symbol_id=1i", "open_price=100i", "high_price=102i",
                            "low_price=99i", "close_price=101i", "volume=10i",
                            "amount=1009i", "trade_count=4i", "source_slot=1i",
                            "source_position=123i")
                    .endsWith(" " + TS * 1_000L);
            assertThat(lines[1])
                    .startsWith("mf_kline_anchor,symbol=BTCUSDT,bar_interval=1m ")
                    .contains("symbol_id=1i", "bucket_start=" + TS + "t")
                    .endsWith(" " + IlpEncoder.KLINE_ANCHOR_TS_MICROS * 1_000L);
        }
    }

    @Test
    void throwsKlineStoreExceptionWhenIlpUnavailable() throws Exception {
        int closedPort;
        try (ServerSocket probe = new ServerSocket(0)) {
            closedPort = probe.getLocalPort();
        }
        try (QuestDbKlineStore store = new QuestDbKlineStore(config(closedPort, 18812))) {
            assertThatThrownBy(() -> store.insertKlines(List.of(new Kline(
                    1, "BTCUSDT", KlineInterval.ONE_MINUTE, TS,
                    100L, 102L, 99L, 101L, 10L, 1_009L, 4L, 1, 123L))))
                    .isInstanceOf(KlineStoreException.class);
            assertThatThrownBy(() -> store.upsertAnchors(List.of(
                    new KlineAnchor(1, "BTCUSDT", KlineInterval.ONE_MINUTE, TS))))
                    .isInstanceOf(KlineStoreException.class);
            assertThat(store.failedWrites()).isEqualTo(2L);
        }
    }

    @Test
    void wrapsPgWireFailuresAsKlineStoreException() throws Exception {
        int closedPort;
        try (ServerSocket probe = new ServerSocket(0)) {
            closedPort = probe.getLocalPort();
        }
        try (QuestDbKlineStore store = new QuestDbKlineStore(config(19009, closedPort))) {
            assertThatThrownBy(() -> store.findAnchor(1, KlineInterval.ONE_MINUTE))
                    .isInstanceOf(KlineStoreException.class);
            assertThatThrownBy(() -> store.findLatestKline(1, KlineInterval.ONE_MINUTE))
                    .isInstanceOf(KlineStoreException.class);
            assertThatThrownBy(() -> store.findKlines(1, KlineInterval.ONE_MINUTE, 10))
                    .isInstanceOf(KlineStoreException.class);
            assertThatThrownBy(store::truncateKlines)
                    .isInstanceOf(KlineStoreException.class);
        }
    }
}
