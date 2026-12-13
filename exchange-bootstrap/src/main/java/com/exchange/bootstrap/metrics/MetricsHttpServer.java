package com.exchange.bootstrap.metrics;

import com.exchange.common.metrics.CoreMetrics;
import com.exchange.common.metrics.CoreMetricsJmx;
import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.lang.management.ManagementFactory;
import javax.management.MBeanServer;
import javax.management.ObjectName;

/** Tiny JDK HTTP endpoint exposing {@link CoreMetrics} in Prometheus text format. */
public final class MetricsHttpServer implements AutoCloseable {

    private final HttpServer server;
    private final ObjectName mBeanName;
    private boolean mBeanRegistered;

    private MetricsHttpServer(HttpServer server, ObjectName mBeanName, boolean mBeanRegistered) {
        this.server = server;
        this.mBeanName = mBeanName;
        this.mBeanRegistered = mBeanRegistered;
    }

    public static MetricsHttpServer start(int port) {
        try {
            HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", port), 0);
            server.createContext("/metrics", exchange -> {
                byte[] body = CoreMetrics.prometheusText().getBytes(StandardCharsets.UTF_8);
                exchange.getResponseHeaders().add("Content-Type", "text/plain; version=0.0.4");
                exchange.sendResponseHeaders(200, body.length);
                try (OutputStream out = exchange.getResponseBody()) {
                    out.write(body);
                }
            });
            server.createContext("/health", exchange -> {
                byte[] body = "{\"status\":\"UP\"}".getBytes(StandardCharsets.UTF_8);
                exchange.getResponseHeaders().add("Content-Type", "application/json");
                exchange.sendResponseHeaders(200, body.length);
                try (OutputStream out = exchange.getResponseBody()) {
                    out.write(body);
                }
            });
            server.setExecutor(null);
            server.start();
            ObjectName objectName = new ObjectName("com.exchange.metrics:type=CoreMetrics");
            MBeanServer mBeanServer = ManagementFactory.getPlatformMBeanServer();
            boolean registered = false;
            if (!mBeanServer.isRegistered(objectName)) {
                try {
                    mBeanServer.registerMBean(new CoreMetricsJmx(), objectName);
                    registered = true;
                } catch (javax.management.InstanceAlreadyExistsException ignored) {
                    // another server instance registered it first
                }
            }
            return new MetricsHttpServer(server, objectName, registered);
        } catch (javax.management.MalformedObjectNameException e) {
            throw new IllegalStateException("invalid metrics MBean name", e);
        } catch (javax.management.MBeanRegistrationException | javax.management.NotCompliantMBeanException e) {
            throw new IllegalStateException("failed to register metrics MBean", e);
        } catch (IOException e) {
            throw new IllegalStateException("failed to start metrics endpoint", e);
        }
    }

    public int port() {
        return server.getAddress().getPort();
    }

    public ObjectName mBeanName() {
        return mBeanName;
    }

    @Override
    public void close() {
        server.stop(0);
        if (mBeanRegistered) {
            try {
                ManagementFactory.getPlatformMBeanServer().unregisterMBean(mBeanName);
            } catch (Exception ignored) {
                // best effort
            }
        }
    }
}