package com.exchange.bootstrap;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.exchange.bootstrap.service.HttpBackupAdminClient;
import com.exchange.common.backup.BackupAdminPort;
import com.exchange.common.backup.BackupModule;
import com.exchange.common.backup.BackupRecord;
import com.exchange.wal.WalCorruptionException;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** Order/Account 备份模式通过 HTTP 调度 admin 备份接口的客户端协议验证（提交备份文件路径）。 */
class HttpBackupAdminClientTest {

    private static final String BACKUP_PATH_1 = "data/backup/order/0/order-0-backup-1.json";
    private static final String BACKUP_PATH_2 = "data/backup/order/0/order-0-backup-2.json";

    private HttpServer server;
    private final AtomicBoolean conflict = new AtomicBoolean();
    private String savedRequestBody;

    @BeforeEach
    void setUp() throws IOException {
        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/internal/backup/latest", exchange -> {
            if (exchange.getRequestURI().getQuery().contains("slot=9")) {
                exchange.sendResponseHeaders(204, -1);
                exchange.close();
                return;
            }
            respond(exchange, 200,
                    "{\"module\":\"ORDER\",\"slot\":0,"
                            + "\"backupPath\":\"" + BACKUP_PATH_2 + "\","
                            + "\"walFile\":\"order-0-wal-1-2.bin\",\"walFileIndex\":0,"
                            + "\"walSequence\":2}");
        });
        server.createContext("/internal/backup/records", exchange -> {
            if ("POST".equals(exchange.getRequestMethod())) {
                savedRequestBody = new String(
                        exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8);
                if (conflict.get()) {
                    respond(exchange, 400,
                            "{\"status\":400,\"error\":\"Bad Request\","
                                    + "\"message\":\"双重序列号异常: sequence=2\"}");
                } else {
                    respond(exchange, 200, "{\"saved\":1,\"duplicates\":1}");
                }
                return;
            }
            String query = exchange.getRequestURI().getQuery();
            if (query.contains("toSequence=2")) {
                respond(exchange, 200, "[{\"module\":\"ORDER\",\"slot\":0,"
                        + "\"backupPath\":\"" + BACKUP_PATH_2 + "\","
                        + "\"walFile\":\"order-0-wal-1-2.bin\",\"walFileIndex\":0,"
                        + "\"walSequence\":2}]");
            } else {
                respond(exchange, 200, "[{\"module\":\"ORDER\",\"slot\":0,"
                        + "\"backupPath\":\"" + BACKUP_PATH_1 + "\","
                        + "\"walFile\":\"order-0-wal-1-1.bin\",\"walFileIndex\":0,"
                        + "\"walSequence\":1},"
                        + "{\"module\":\"ORDER\",\"slot\":0,"
                        + "\"backupPath\":\"" + BACKUP_PATH_2 + "\","
                        + "\"walFile\":\"order-0-wal-1-2.bin\",\"walFileIndex\":0,"
                        + "\"walSequence\":2}]");
            }
        });
        server.start();
    }

    @AfterEach
    void tearDown() {
        server.stop(0);
    }

    @Test
    void queriesLatestListsRecordsAndSavesIdempotently() {
        String base = "http://127.0.0.1:" + server.getAddress().getPort();
        HttpBackupAdminClient client = new HttpBackupAdminClient(base, 2_000L);

        BackupRecord latest = client.findLatest(BackupModule.ORDER, 0).orElseThrow();
        assertThat(latest.walSequence()).isEqualTo(2L);
        assertThat(latest.backupPath()).isEqualTo(BACKUP_PATH_2);
        assertThat(client.findLatest(BackupModule.ORDER, 9)).isEmpty();

        List<BackupRecord> records =
                client.listRecords(BackupModule.ORDER, 0, 0L, null, 100);
        assertThat(records).extracting(BackupRecord::walSequence).containsExactly(1L, 2L);
        assertThat(records).extracting(BackupRecord::backupPath)
                .containsExactly(BACKUP_PATH_1, BACKUP_PATH_2);
        List<BackupRecord> range =
                client.listRecords(BackupModule.ORDER, 0, 1L, 2L, 1);
        assertThat(range).hasSize(1);
        assertThat(range.get(0).walSequence()).isEqualTo(2L);

        BackupAdminPort.SaveResult result = client.saveRecords(List.of(new BackupRecord(
                BackupModule.ORDER, 0, BACKUP_PATH_2, "order-0-wal-1-2.bin", 0L, 2L)));
        assertThat(result.saved()).isEqualTo(1);
        assertThat(result.duplicates()).isEqualTo(1);
        assertThat(savedRequestBody)
                .contains("\"records\"")
                .contains("\"backupPath\":\"" + BACKUP_PATH_2 + "\"")
                .doesNotContain("payload");

        conflict.set(true);
        assertThatThrownBy(() -> client.saveRecords(List.of(new BackupRecord(
                BackupModule.ORDER, 0, "data/backup/order/0/other.json",
                "order-0-wal-1-2.bin", 0L, 2L))))
                .isInstanceOf(WalCorruptionException.class)
                .hasMessageContaining("双重序列号异常");
    }

    private static void respond(HttpExchange exchange, int status, String body)
            throws IOException {
        byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
        exchange.getResponseHeaders().set("Content-Type", "application/json; charset=utf-8");
        exchange.sendResponseHeaders(status, bytes.length);
        exchange.getResponseBody().write(bytes);
        exchange.close();
    }
}
