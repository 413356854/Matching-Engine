package com.exchange.gateway.batch;

import com.exchange.common.market.RejectReason;
import com.exchange.common.market.Side;
import com.exchange.gateway.order.GatewayOrderHandler;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.util.LinkedHashMap;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.Executors;
import java.util.concurrent.ThreadPoolExecutor;

/**
 * 仅本地压测使用的 HTTP 批量下单接口：{@code POST /batchTest?...}。
 *
 * <p>参数：orders、userId、symbolId（或 symbol=BTC-USDT/ETH-USDT）、side（BUY/SELL 或 0/1）、
 * price、quantity；可选 clientOrderIdPrefix。orderId 由系统内部统一生成，不接受请求端指定。</p>
 *
 * <p>默认关闭（{@code gateway.batch-test.enabled=false}），仅绑定 127.0.0.1；
 * 该接口绕过 TCP/SBE/限流，直接调用 Gateway 正式的 {@code submit}，仅用于模拟 Gateway 集群。</p>
 */
public final class BatchTestHttpServer implements AutoCloseable {

    private static final System.Logger LOG =
            System.getLogger(BatchTestHttpServer.class.getName());

    private final HttpServer server;
    private final ThreadPoolExecutor executor;
    private final GatewayBatchTester tester;
    private final int maxOrders;

    private BatchTestHttpServer(
            HttpServer server, ThreadPoolExecutor executor, GatewayBatchTester tester, int maxOrders) {
        this.server = server;
        this.executor = executor;
        this.tester = tester;
        this.maxOrders = maxOrders;
    }

    public static BatchTestHttpServer start(
            String host,
            int port,
            GatewayOrderHandler handler,
            int maxOrders,
            int threads) throws IOException {
        if (maxOrders <= 0) {
            maxOrders = 1_000_000;
        }
        if (threads <= 0) {
            threads = 4;
        }
        HttpServer server = HttpServer.create(
                new InetSocketAddress(host == null || host.isBlank() ? "127.0.0.1" : host, port), 0);
        ThreadPoolExecutor executor = (ThreadPoolExecutor) Executors.newFixedThreadPool(threads, runnable -> {
            Thread thread = new Thread(runnable, "gateway-batch-test");
            thread.setDaemon(true);
            return thread;
        });
        server.setExecutor(executor);
        BatchTestHttpServer result = new BatchTestHttpServer(
                server, executor, new GatewayBatchTester(handler), maxOrders);
        server.createContext("/batchTest", result::handle);
        server.start();
        LOG.log(System.Logger.Level.INFO,
                "gateway batchTest listening: http://{0}:{1}/batchTest (maxOrders={2}, threads={3})",
                host, Integer.toString(result.port()), maxOrders, threads);
        return result;
    }

    public int port() {
        return server.getAddress().getPort();
    }

    public int activeRequests() {
        return executor.getActiveCount();
    }

    public int queuedRequests() {
        return executor.getQueue().size();
    }

    public int threads() {
        return executor.getMaximumPoolSize();
    }

    private void handle(HttpExchange exchange) throws IOException {
        try {
            if (!"POST".equalsIgnoreCase(exchange.getRequestMethod())) {
                sendJson(exchange, 405, "{\"error\":\"use POST /batchTest\"}");
                return;
            }
            Map<String, String> params = query(exchange.getRequestURI().getRawQuery());
            int orders = requiredInt(params, "orders");
            if (orders > maxOrders) {
                throw new IllegalArgumentException(
                        "orders must be <= " + maxOrders);
            }
            long userId = requiredLong(params, "userId");
            int symbolId = symbolId(params);
            byte side = side(params.get("side"));
            long price = requiredLong(params, "price");
            long quantity = requiredLong(params, "quantity");
            String prefix = params.getOrDefault("clientOrderIdPrefix", "batch-");
            BatchTestResult result = tester.batchTest(new BatchTestRequest(
                    orders, userId, symbolId, side, price, quantity, prefix));
            sendJson(exchange, 200, toJson(result));
        } catch (IllegalArgumentException e) {
            sendJson(exchange, 400, "{\"error\":\"" + escape(e.getMessage()) + "\"}");
        } catch (Exception e) {
            LOG.log(System.Logger.Level.ERROR, "batchTest failed", e);
            sendJson(exchange, 500, "{\"error\":\"" + escape(e.toString()) + "\"}");
        } finally {
            exchange.close();
        }
    }

    private static int symbolId(Map<String, String> params) {
        String raw = params.get("symbolId");
        if (raw != null && !raw.isBlank()) {
            return Integer.parseInt(raw.trim());
        }
        String symbol = params.get("symbol");
        if (symbol == null || symbol.isBlank()) {
            throw new IllegalArgumentException("missing parameter: symbolId (or symbol)");
        }
        return switch (symbol.trim().toUpperCase(Locale.ROOT).replace('/', '-')) {
            case "BTC-USDT", "BTCUSDT" -> 1;
            case "ETH-USDT", "ETHUSDT" -> 2;
            default -> throw new IllegalArgumentException(
                    "unknown symbol: " + symbol + " (use BTC-USDT/ETH-USDT or symbolId)");
        };
    }

    private static byte side(String raw) {
        if (raw == null || raw.isBlank()) {
            throw new IllegalArgumentException("missing parameter: side");
        }
        return switch (raw.trim().toUpperCase(Locale.ROOT)) {
            case "BUY", "0" -> Side.BUY.code();
            case "SELL", "1" -> Side.SELL.code();
            default -> throw new IllegalArgumentException("side must be BUY/SELL or 0/1");
        };
    }

    private static int requiredInt(Map<String, String> params, String name) {
        String raw = params.get(name);
        if (raw == null || raw.isBlank()) {
            throw new IllegalArgumentException("missing parameter: " + name);
        }
        return Integer.parseInt(raw.trim());
    }

    private static long requiredLong(Map<String, String> params, String name) {
        String raw = params.get(name);
        if (raw == null || raw.isBlank()) {
            throw new IllegalArgumentException("missing parameter: " + name);
        }
        return Long.parseLong(raw.trim());
    }

    private static Map<String, String> query(String rawQuery) {
        Map<String, String> params = new LinkedHashMap<>();
        if (rawQuery == null || rawQuery.isBlank()) {
            return params;
        }
        for (String part : rawQuery.split("&")) {
            int equals = part.indexOf('=');
            if (equals <= 0) {
                continue;
            }
            String key = URLDecoder.decode(part.substring(0, equals), StandardCharsets.UTF_8);
            String value = URLDecoder.decode(part.substring(equals + 1), StandardCharsets.UTF_8);
            params.put(key, value);
        }
        return params;
    }

    private static String toJson(BatchTestResult result) {
        StringBuilder json = new StringBuilder(256);
        json.append("{\"requested\":").append(result.requested())
                .append(",\"submitted\":").append(result.submitted())
                .append(",\"accepted\":").append(result.accepted())
                .append(",\"rejected\":").append(result.rejected())
                .append(",\"trades\":").append(result.trades())
                .append(",\"elapsedMs\":").append(formatMs(result.elapsedNanos()))
                .append(",\"p50Ms\":").append(formatMs(result.p50Nanos()))
                .append(",\"p99Ms\":").append(formatMs(result.p99Nanos()))
                .append(",\"maxMs\":").append(formatMs(result.maxNanos()))
                .append(",\"meanMs\":").append(formatMs(result.meanNanos()))
                .append(",\"rejectReasons\":{");
        boolean first = true;
        for (Map.Entry<Byte, Long> entry : result.rejectReasons().entrySet()) {
            if (!first) {
                json.append(',');
            }
            first = false;
            json.append('"').append(reasonName(entry.getKey())).append("\":")
                    .append(entry.getValue());
        }
        json.append("}}");
        return json.toString();
    }

    private static String reasonName(byte code) {
        try {
            return RejectReason.of(code).name();
        } catch (IllegalArgumentException e) {
            return "REASON_" + code;
        }
    }

    private static String formatMs(long nanos) {
        return String.format(Locale.ROOT, "%.3f", nanos / 1_000_000.0);
    }

    private static String escape(String value) {
        if (value == null) {
            return "";
        }
        return value.replace("\\", "\\\\")
                .replace("\"", "\\\"")
                .replace("\r", "\\r")
                .replace("\n", "\\n");
    }

    private static void sendJson(HttpExchange exchange, int status, String json) throws IOException {
        byte[] body = json.getBytes(StandardCharsets.UTF_8);
        exchange.getResponseHeaders().set("Content-Type", "application/json; charset=utf-8");
        exchange.sendResponseHeaders(status, body.length);
        try (OutputStream out = exchange.getResponseBody()) {
            out.write(body);
        }
    }

    @Override
    public void close() {
        server.stop(0);
        executor.shutdownNow();
    }
}
