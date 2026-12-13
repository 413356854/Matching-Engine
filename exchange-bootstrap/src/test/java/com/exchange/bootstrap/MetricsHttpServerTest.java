package com.exchange.bootstrap;

import static org.assertj.core.api.Assertions.assertThat;

import com.exchange.bootstrap.metrics.MetricsHttpServer;
import com.exchange.common.metrics.CoreMetrics;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.lang.management.ManagementFactory;
import org.junit.jupiter.api.Test;

class MetricsHttpServerTest {

    @Test
    void exposesPrometheusTextAndHealth() throws Exception {
        CoreMetrics.resetForTests();
        CoreMetrics.gatewayRequest();
        try (MetricsHttpServer server = MetricsHttpServer.start(0)) {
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
            Object value = ManagementFactory.getPlatformMBeanServer().getAttribute(
                    new javax.management.ObjectName("com.exchange.metrics:type=CoreMetrics"), "GatewayRequests");
            assertThat(((Number) value).longValue()).isEqualTo(1L);
        }
    }
}