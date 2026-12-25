package com.exchange.history;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;

class QuestDbAeronCheckpointStoreTest {

    @Test
    void savesCheckpointAsIlpUpsertLineWithFixedTimestamp() throws Exception {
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
                    Map.of(), Map.of(), false);
            try (QuestDbAeronCheckpointStore store = new QuestDbAeronCheckpointStore(config)) {
                store.save(new AeronCheckpoint(
                        1_300, AeronCheckpoint.KIND_ORDER_HISTORY, 7L, 2_048L));
            }
            reader.join(5_000L);

            String line = received.get();
            assertThat(line).startsWith(
                    "aeron_checkpoint,stream_id=1300,kind=ORDER_HISTORY "
                            + "recording_id=7i,position=2048i,updated_at=");
            // ts 固定为 CHECKPOINT_TS_BASE_MICROS + streamId（微秒），ILP 行尾是纳秒
            long expectedTsNanos =
                    (QuestDbAeronCheckpointStore.CHECKPOINT_TS_BASE_MICROS + 1_300L) * 1_000L;
            assertThat(line).endsWith(" " + expectedTsNanos + "\n");
        }
    }

    @Test
    void parsesCheckpointRowsAndSkipsInvalidLines() {
        PgWireClient.ResultSet result = new PgWireClient.ResultSet(
                List.of("stream_id", "kind", "recording_id", "position"),
                List.of(
                        List.of("1300", "ORDER_HISTORY", "7", "2048"),
                        List.of("1400", "TRADE", "8", "4096"),
                        List.of("1600", "FUNDS_FLOW", "9", "8192"),
                        List.of("bad", "TRADE", "9", "100"),
                        List.of("1301", "ORDER_HISTORY", "x", "100")));

        Map<Integer, AeronCheckpoint> parsed = QuestDbAeronCheckpointStore.parse(result);

        assertThat(parsed).containsOnlyKeys(1_300, 1_400, 1_600);
        assertThat(parsed.get(1_300)).isEqualTo(new AeronCheckpoint(
                1_300, AeronCheckpoint.KIND_ORDER_HISTORY, 7L, 2_048L));
        assertThat(parsed.get(1_400)).isEqualTo(new AeronCheckpoint(
                1_400, AeronCheckpoint.KIND_TRADE, 8L, 4_096L));
        assertThat(parsed.get(1_600)).isEqualTo(new AeronCheckpoint(
                1_600, AeronCheckpoint.KIND_FUNDS_FLOW, 9L, 8_192L));
    }

    @Test
    void schemaDefinesAeronCheckpointUpsertTable() {
        assertThat(HistorySchema.ddl()).anySatisfy(sql -> {
            assertThat(sql).startsWith("create table if not exists aeron_checkpoint (");
            assertThat(sql).contains("timestamp(ts) partition by day");
            assertThat(sql).contains("dedup upsert keys(ts, stream_id)");
        });
    }
}
