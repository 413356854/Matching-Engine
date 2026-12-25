package com.exchange.admin.service;

import static org.assertj.core.api.Assertions.assertThat;

import com.exchange.admin.web.AdminDtos;
import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.nio.charset.StandardCharsets;
import java.util.List;
import org.junit.jupiter.api.Test;

class QueueMonitorServiceTest {

    private static final String BODY = """
            {"queues":[
              {"name":"wal-order-slot-0-records","size":12,"capacity":-1,"utilization":-1},
              {"name":"wal-account-slot-1-records","size":7,"capacity":-1,"utilization":-1},
              {"name":"order-slot-0-consumed-records","size":5,"capacity":-1,"utilization":-1}
            ]}
            """;

    @Test
    void aggregatesQueueRecordCountsFromAllSources() throws Exception {
        HttpServer server = startQueuesServer(BODY);
        try {
            String base = "http://127.0.0.1:" + server.getAddress().getPort() + "/";
            QueueMonitorService service = new QueueMonitorService(
                    true,
                    List.of(
                            new QueueMonitorService.Source("wal", base),
                            new QueueMonitorService.Source("gateway", base),
                            new QueueMonitorService.Source("order", base),
                            new QueueMonitorService.Source("account", base)),
                    1_000L);
            AdminDtos.QueueMonitorView view = service.snapshot();
            assertThat(view.enabled()).isTrue();
            assertThat(view.sources()).hasSize(4);
            assertThat(view.sources()).extracting(AdminDtos.QueueSourceView::service)
                    .containsExactly("wal", "gateway", "order", "account");
            for (AdminDtos.QueueSourceView source : view.sources()) {
                assertThat(source.reachable()).isTrue();
                assertThat(source.error()).isNull();
                assertThat(source.queues()).hasSize(3);
            }
            AdminDtos.QueueRecordView first = view.sources().get(0).queues().get(0);
            assertThat(first.name()).isEqualTo("wal-order-slot-0-records");
            assertThat(first.records()).isEqualTo(12L);
            assertThat(first.capacity()).isEqualTo(-1);
            assertThat(first.utilization()).isEqualTo(-1.0);
            // 返回前按主链下单流程排序：Order Slot 累计记录在 Account WAL 之前。
            assertThat(view.sources().get(0).queues().get(1).name())
                    .isEqualTo("order-slot-0-consumed-records");
            assertThat(view.sources().get(0).queues().get(1).records()).isEqualTo(5L);
            assertThat(view.sources().get(0).queues().get(2).name())
                    .isEqualTo("wal-account-slot-1-records");
            assertThat(view.sources().get(0).queues().get(2).records()).isEqualTo(7L);
        } finally {
            server.stop(0);
        }
    }

    @Test
    void unreachableSourceDoesNotFailOtherSources() throws Exception {
        HttpServer server = startQueuesServer(BODY);
        try {
            String reachable = "http://127.0.0.1:" + server.getAddress().getPort();
            String unreachable = "http://127.0.0.1:" + unusedPort();
            QueueMonitorService service = new QueueMonitorService(
                    true,
                    List.of(
                            new QueueMonitorService.Source("wal", reachable),
                            new QueueMonitorService.Source("gateway", unreachable)),
                    500L);
            AdminDtos.QueueMonitorView view = service.snapshot();
            assertThat(view.sources()).hasSize(2);
            assertThat(view.sources().get(0).reachable()).isTrue();
            assertThat(view.sources().get(0).queues()).hasSize(3);
            assertThat(view.sources().get(1).reachable()).isFalse();
            assertThat(view.sources().get(1).error()).isNotBlank();
            assertThat(view.sources().get(1).queues()).isEmpty();
        } finally {
            server.stop(0);
        }
    }

    @Test
    void disabledMonitorDoesNotQueryServices() {
        QueueMonitorService service = new QueueMonitorService(
                false,
                List.of(new QueueMonitorService.Source("wal", "http://127.0.0.1:1")),
                500L);
        AdminDtos.QueueMonitorView view = service.snapshot();
        assertThat(view.enabled()).isFalse();
        assertThat(view.sources()).isEmpty();
    }

    @Test
    void parsesQueuesJsonWithEmptyList() {
        assertThat(QueueMonitorService.parseQueues("{\"queues\":[]}")).isEmpty();
        assertThat(QueueMonitorService.parseQueues(null)).isEmpty();
    }

    @Test
    void parsesWatermarkReadingsAndSortsByDownstreamFlow() {
        String body = """
                {"queues":[
                  {"name":"wal-settle-watermark-records","size":25000,"capacity":-1,"utilization":-1},
                  {"name":"wal-account-slot-0-aeron","size":0,"capacity":4194304,"utilization":0.0000},
                  {"name":"wal-freeze-ack-watermark-records","size":-2,"capacity":-1,"utilization":-1},
                  {"name":"order-submit-wal-aeron","size":128,"capacity":1024,"utilization":0.1250},
                  {"name":"wal-freeze-watermark-records","size":40000,"capacity":-1,"utilization":-1},
                  {"name":"order-update-slot-0-aeron","size":64,"capacity":1024,"utilization":0.0625}
                ]}
                """;
        List<AdminDtos.QueueRecordView> records = QueueMonitorService.parseQueues(body);
        // 排序：Order Submit WAL → Order update 入口 → Account Slot → 三条水位线。
        assertThat(records).extracting(AdminDtos.QueueRecordView::name)
                .containsExactly(
                        "order-submit-wal-aeron",
                        "order-update-slot-0-aeron",
                        "wal-account-slot-0-aeron",
                        "wal-freeze-ack-watermark-records",
                        "wal-freeze-watermark-records",
                        "wal-settle-watermark-records");
        AdminDtos.QueueRecordView ack = records.get(3);
        assertThat(ack.records()).isEqualTo(-2L);
        assertThat(ack.capacity()).isEqualTo(-1);
        assertThat(ack.utilization()).isEqualTo(-1.0);
        AdminDtos.QueueRecordView freeze = records.get(4);
        assertThat(freeze.records()).isEqualTo(40000L);
        AdminDtos.QueueRecordView settle = records.get(5);
        assertThat(settle.records()).isEqualTo(25000L);
    }

    @Test
    void parsesOrderWalIngressRingAndWriterPendingQueues() {
        String body = """
                {"queues":[
                  {"name":"wal-order-queue-records","size":100,"capacity":-1,"utilization":-1},
                  {"name":"wal-order-slot-0-ring","size":200,"capacity":65536,"utilization":0.0031},
                  {"name":"wal-order-slot-0-writer-pending-records","size":1024,"capacity":1024,"utilization":1.0000}
                ]}
                """;
        List<AdminDtos.QueueRecordView> records = QueueMonitorService.parseQueues(body);
        assertThat(records).extracting(AdminDtos.QueueRecordView::name)
                .containsExactly(
                        "wal-order-queue-records",
                        "wal-order-slot-0-ring",
                        "wal-order-slot-0-writer-pending-records");
        assertThat(records.get(0).records()).isEqualTo(100L);
        assertThat(records.get(0).capacity()).isEqualTo(-1);
        assertThat(records.get(2).utilization()).isEqualTo(1.0);
    }

    private static HttpServer startQueuesServer(String body) throws IOException {
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/queues", exchange -> {
            byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
            exchange.getResponseHeaders().add("Content-Type", "application/json");
            exchange.sendResponseHeaders(200, bytes.length);
            try (OutputStream out = exchange.getResponseBody()) {
                out.write(bytes);
            }
        });
        server.start();
        return server;
    }

    private static int unusedPort() throws IOException {
        try (ServerSocket socket = new ServerSocket(0)) {
            return socket.getLocalPort();
        }
    }
}
