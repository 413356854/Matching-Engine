package com.exchange.bootstrap.metrics;

import com.exchange.common.metrics.CoreMetrics;
import com.exchange.common.metrics.CoreMetricsJmx;
import com.exchange.common.trace.Trace;
import com.exchange.wal.metrics.QueueMetricsRegistry;
import com.sun.net.httpserver.HttpHandler;
import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.lang.management.ManagementFactory;
import java.util.Map;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.function.Supplier;
import javax.management.MBeanServer;
import javax.management.ObjectName;

/** Tiny JDK HTTP endpoint exposing {@link CoreMetrics} in Prometheus text format. */
public final class MetricsHttpServer implements AutoCloseable {

    private final HttpServer server;
    private final ObjectName mBeanName;
    private boolean mBeanRegistered;
    private final ExecutorService executor;

    private MetricsHttpServer(
            HttpServer server,
            ObjectName mBeanName,
            boolean mBeanRegistered,
            ExecutorService executor) {
        this.server = server;
        this.mBeanName = mBeanName;
        this.mBeanRegistered = mBeanRegistered;
        this.executor = executor;
    }

    public static MetricsHttpServer start(int port) {
        return start(port, Map.of());
    }

    /**
     * 启动通用指标端点，并额外注册调用方提供的只读 JSON 端点。
     *
     * @param jsonEndpoints 路径（以 {@code /} 开头）→ JSON 内容供应器
     */
    public static MetricsHttpServer start(int port, Map<String, Supplier<String>> jsonEndpoints) {
        return start(port, jsonEndpoints, Map.of());
    }

    /**
     * 启动通用指标端点，并注册只读 JSON 端点与需要自行解析请求的 HTTP 处理器。
     *
     * <p>存在 {@code handlers} 时使用 4 线程守护线程池执行请求（避免阻塞查询拖慢
     * {@code /health} 与其它监控端点）；否则保持单线程默认执行器。</p>
     *
     * @param jsonEndpoints 路径（以 {@code /} 开头）→ JSON 内容供应器
     * @param handlers      路径（以 {@code /} 开头）→ {@link HttpHandler}
     */
    public static MetricsHttpServer start(
            int port,
            Map<String, Supplier<String>> jsonEndpoints,
            Map<String, HttpHandler> handlers) {
        ExecutorService executor = null;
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
            server.createContext("/queues", exchange -> {
                byte[] body = QueueMetricsRegistry.json().getBytes(StandardCharsets.UTF_8);
                exchange.getResponseHeaders().add("Content-Type", "application/json");
                exchange.sendResponseHeaders(200, body.length);
                try (OutputStream out = exchange.getResponseBody()) {
                    out.write(body);
                }
            });
            server.createContext("/trace", exchange -> {
                byte[] body = Trace.json().getBytes(StandardCharsets.UTF_8);
                exchange.getResponseHeaders().add("Content-Type", "application/json; charset=utf-8");
                exchange.sendResponseHeaders(200, body.length);
                try (OutputStream out = exchange.getResponseBody()) {
                    out.write(body);
                }
            });
            if (jsonEndpoints != null) {
                for (Map.Entry<String, Supplier<String>> endpoint : jsonEndpoints.entrySet()) {
                    String path = endpoint.getKey();
                    if (path == null || !path.startsWith("/")) {
                        throw new IllegalArgumentException(
                                "JSON endpoint path must start with '/': " + path);
                    }
                    Supplier<String> bodySupplier = endpoint.getValue();
                    server.createContext(path, exchange -> {
                        byte[] body = bodySupplier.get().getBytes(StandardCharsets.UTF_8);
                        exchange.getResponseHeaders().add(
                                "Content-Type", "application/json; charset=utf-8");
                        exchange.sendResponseHeaders(200, body.length);
                        try (OutputStream out = exchange.getResponseBody()) {
                            out.write(body);
                        }
                    });
                }
            }
            if (handlers != null) {
                for (Map.Entry<String, HttpHandler> endpoint : handlers.entrySet()) {
                    String path = endpoint.getKey();
                    if (path == null || !path.startsWith("/")) {
                        throw new IllegalArgumentException(
                                "HTTP handler path must start with '/': " + path);
                    }
                    if (endpoint.getValue() == null) {
                        throw new IllegalArgumentException(
                                "HTTP handler must not be null: " + path);
                    }
                    server.createContext(path, endpoint.getValue());
                }
            }
            if (handlers != null && !handlers.isEmpty()) {
                executor = Executors.newFixedThreadPool(4, runnable -> {
                    Thread thread = new Thread(runnable, "http-endpoint-worker");
                    thread.setDaemon(true);
                    return thread;
                });
                server.setExecutor(executor);
            } else {
                server.setExecutor(null);
            }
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
            return new MetricsHttpServer(server, objectName, registered, executor);
        } catch (javax.management.MalformedObjectNameException e) {
            shutdownExecutor(executor);
            throw new IllegalStateException("invalid metrics MBean name", e);
        } catch (javax.management.MBeanRegistrationException | javax.management.NotCompliantMBeanException e) {
            shutdownExecutor(executor);
            throw new IllegalStateException("failed to register metrics MBean", e);
        } catch (IOException e) {
            shutdownExecutor(executor);
            throw new IllegalStateException("failed to start metrics endpoint", e);
        }
    }

    private static void shutdownExecutor(ExecutorService executor) {
        if (executor != null) {
            executor.shutdownNow();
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
        shutdownExecutor(executor);
        if (mBeanRegistered) {
            try {
                ManagementFactory.getPlatformMBeanServer().unregisterMBean(mBeanName);
            } catch (Exception ignored) {
                // best effort
            }
        }
    }
}
