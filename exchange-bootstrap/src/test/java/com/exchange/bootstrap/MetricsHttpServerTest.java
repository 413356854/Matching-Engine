package com.exchange.bootstrap;

import static org.assertj.core.api.Assertions.assertThat;

import com.exchange.bootstrap.metrics.MetricsHttpServer;
import com.exchange.common.metrics.CoreMetrics;
import com.exchange.wal.metrics.QueueMetrics;
import com.exchange.wal.metrics.QueueMetricsRegistry;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.lang.management.ManagementFactory;
import java.util.Map;
import org.junit.jupiter.api.Test;

class MetricsHttpServerTest {

    @Test
    void exposesPrometheusTextAndHealth() throws Exception {
        CoreMetrics.resetForTests();
        CoreMetrics.gatewayRequest();
        try (MetricsHttpServer server = MetricsHttpServer.start(
                0, Map.of("/order-lanes", () -> "{\"lanes\":[{\"lane\":\"insert\"}]}"))) {
            HttpClient client = HttpClient.newHttpClient();
            HttpResponse<String> metrics = client.send(
                    HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + server.port() + "/metrics")).GET().build(),
                    HttpResponse.BodyHandlers.ofString());
            assertThat(metrics.statusCode()).isEqualTo(200);
            assertThat(metrics.body()).contains("gateway_requests_total 1");
            HttpResponse<String> health = client.send(
                    HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + server.port() + "/health")).GET().build(),
                    HttpResponse.BodyHandlers.ofString());
            assertThat(health.statusCode()).isEqualTo(200);
            assertThat(health.body()).contains("UP");
            HttpResponse<String> trace = client.send(
                    HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + server.port() + "/trace")).GET().build(),
                    HttpResponse.BodyHandlers.ofString());
            assertThat(trace.statusCode()).isEqualTo(200);
            assertThat(trace.body()).contains("\"scopes\":[");
            HttpResponse<String> laneTimings = client.send(
                    HttpRequest.newBuilder(
                            URI.create("http://127.0.0.1:" + server.port() + "/order-lanes")).GET().build(),
                    HttpResponse.BodyHandlers.ofString());
            assertThat(laneTimings.statusCode()).isEqualTo(200);
            assertThat(laneTimings.headers().firstValue("Content-Type").orElse(""))
                    .contains("application/json");
            assertThat(laneTimings.body()).isEqualTo("{\"lanes\":[{\"lane\":\"insert\"}]}");
            QueueMetricsRegistry.register(QueueMetrics.of("test-queue", () -> 3L, () -> 10));
            try {
                HttpResponse<String> queues = client.send(
                        HttpRequest.newBuilder(
                                URI.create("http://127.0.0.1:" + server.port() + "/queues")).GET().build(),
                        HttpResponse.BodyHandlers.ofString());
                assertThat(queues.statusCode()).isEqualTo(200);
                assertThat(queues.body()).contains("\"name\":\"test-queue\"")
                        .contains("\"size\":3")
                        .contains("\"capacity\":10");
            } finally {
                QueueMetricsRegistry.unregister("test-queue");
            }
            Object value = ManagementFactory.getPlatformMBeanServer().getAttribute(
                    new javax.management.ObjectName("com.exchange.metrics:type=CoreMetrics"), "GatewayRequests");
            assertThat(((Number) value).longValue()).isEqualTo(1L);
        }
    }
}
