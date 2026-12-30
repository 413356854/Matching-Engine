package com.exchange.bootstrap.tools;

import com.exchange.common.api.OrderRequest;
import com.exchange.common.market.OrderType;
import com.exchange.common.market.Side;
import com.exchange.gateway.net.GatewayFrames;
import com.exchange.transport.sbe.MessageHeaderDecoder;
import com.exchange.transport.sbe.OrderAcceptedDecoder;
import com.exchange.transport.sbe.OrderRejectedDecoder;
import java.io.BufferedInputStream;
import java.io.DataInputStream;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.WebSocket;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import org.agrona.concurrent.UnsafeBuffer;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

/**
 * 委托通知端到端延迟测试探针：
 * <ul>
 *   <li>通过 WebSocket {@code /ws/orderbook} 发送 {@code subscribeUser} 订阅用户委托通知；</li>
 *   <li>通过 Gateway TCP 逐笔串行发送 NewOrder 帧，等待 {@code ORDER_ACCEPTED} 后按用户
 *       {@code clientOrderId} 对标等待 WebSocket 推送的 {@code orderNotification}
 *       （通知同时携带系统 {@code orderId} 与 {@code clientOrderId}）；</li>
 *   <li>报告“下单（TCP 发帧）→ 收到委托成功/成交/撤消/订单失败通知”的客户端延迟，
 *       并同时输出服务端通知里的 {@code latencyMicros/updateLatencyMicros/notifyLatencyMicros}
 *       与高精度时间戳。</li>
 * </ul>
 *
 * <p>延迟口径：从 TCP 写出 NewOrder 帧到 WebSocket 收到对应委托状态通知；不等待历史落库。
 * 支持 {@code --expect-status=ANY|NEW|FILLED|PARTIALLY_FILLED|CANCELED|REJECTED} 指定要等待的
 * 状态（默认 ANY，取该委托第一条状态通知）。</p>
 *
 * <pre>
 * 用法：
 * OrderNotificationLatencyProbe [--host=127.0.0.1] [--port=9090]
 *     [--ws=ws://127.0.0.1:9108/ws/orderbook]
 *     [--user=101] [--symbol=1] [--side=BUY|SELL]
 *     [--type=LIMIT|MARKET] [--price=100] [--qty=1] [--amount=0]
 *     [--warmup=5] [--orders=30] [--timeout-ms=8000]
 *     [--expect-status=ANY] [--csv=path] [--tag=...]
 * </pre>
 */
public final class OrderNotificationLatencyProbe {

    private static final JsonMapper MAPPER = JsonMapper.builder().build();
    private static final int MAX_FRAME = 1 * 1024 * 1024;

    /** 与服务端 {@code OrderChainTrace.Stage} 的 key 保持一致。 */
    private static final List<String> STAGE_KEYS = List.of(
            "gw_ingress", "gw_submit_done", "gw_resp_done",
            "wal_submit_recv", "wal_submit_flush", "wal_submit_offered",
            "order_insert_recv", "order_insert_exec", "order_freeze_offered",
            "wal_freeze_recv", "wal_freeze_offered",
            "account_recv", "account_freeze_done", "account_ack_offered",
            "wal_freezeack_recv", "wal_freezeack_flush", "wal_freezeack_offered",
            "order_update_recv", "order_update_exec", "order_notify_offered",
            "ws_recv", "ws_dispatch_start");

    private static final String CLIENT_SEND = "client_send";
    private static final String CLIENT_TCP_ACCEPT = "client_tcp_accept";
    private static final String CLIENT_RECV = "client_recv";

    /**
     * 分段口径：上一节点 → 下一节点。节点时间戳均为同一主机 {@code System.nanoTime()}
     * 单调纳秒（服务端由 {@code OrderChainTrace} 记录，客户端由探针记录），可直接相减。
     */
    private record Segment(String name, String from, String to) {
    }

    private static final List<Segment> SEGMENTS = List.of(
            new Segment("send_to_gw", CLIENT_SEND, "gw_ingress"),
            new Segment("gw_exec", "gw_ingress", "gw_submit_done"),
            new Segment("gw_resp", "gw_submit_done", "gw_resp_done"),
            new Segment("gw_resp_to_tcp_accept", "gw_resp_done", CLIENT_TCP_ACCEPT),
            new Segment("gw_to_wal_submit", "gw_submit_done", "wal_submit_recv"),
            new Segment("wal_submit_batch_wait", "wal_submit_recv", "wal_submit_flush"),
            new Segment("wal_submit_exec", "wal_submit_flush", "wal_submit_offered"),
            new Segment("wal_to_order_insert", "wal_submit_offered", "order_insert_recv"),
            new Segment("order_insert_exec", "order_insert_recv", "order_insert_exec"),
            new Segment("order_insert_finish", "order_insert_exec", "order_freeze_offered"),
            new Segment("order_to_wal_freeze", "order_freeze_offered", "wal_freeze_recv"),
            new Segment("wal_freeze_exec", "wal_freeze_recv", "wal_freeze_offered"),
            new Segment("wal_to_account", "wal_freeze_offered", "account_recv"),
            new Segment("account_freeze_exec", "account_recv", "account_freeze_done"),
            new Segment("account_ack", "account_freeze_done", "account_ack_offered"),
            new Segment("account_to_wal_freezeack", "account_ack_offered", "wal_freezeack_recv"),
            new Segment("wal_freezeack_batch_wait", "wal_freezeack_recv", "wal_freezeack_flush"),
            new Segment("wal_freezeack_exec", "wal_freezeack_flush", "wal_freezeack_offered"),
            new Segment("wal_to_order_update", "wal_freezeack_offered", "order_update_recv"),
            new Segment("order_update_exec", "order_update_recv", "order_update_exec"),
            new Segment("order_update_finish", "order_update_exec", "order_notify_offered"),
            new Segment("order_to_ws", "order_notify_offered", "ws_recv"),
            new Segment("ws_decode", "ws_recv", "ws_dispatch_start"),
            new Segment("ws_dispatch_to_client", "ws_dispatch_start", CLIENT_RECV));

    private OrderNotificationLatencyProbe() {
    }

    private record Options(
            String host,
            int port,
            String ws,
            long userId,
            int symbolId,
            Side side,
            OrderType orderType,
            long price,
            long quantity,
            long amount,
            int warmup,
            int orders,
            long timeoutMillis,
            String expectStatus,
            String csvPath,
            String tag) {
    }

    private record Response(short type, byte[] payload) {
    }

    private record Notification(
            long receivedNanos,
            long orderId,
            String clientOrderId,
            String status,
            String reason,
            long latencyMicros,
            long updateLatencyMicros,
            long notifyLatencyMicros,
            long submittedAtMicros,
            long updatedAtMicros,
            long notifiedAtMicros,
            String submittedAt,
            String updatedAt,
            String notifiedAt,
            Map<String, Long> stages) {
    }

    private record Sample(
            int seq,
            String phase,
            long orderId,
            String status,
            String reason,
            long tcpAcceptNanos,
            long notifyLatencyNanos,
            long serverLatencyMicros,
            long updateLatencyMicros,
            long notifyLatencyMicros,
            long submittedAtMicros,
            long updatedAtMicros,
            long notifiedAtMicros,
            long sendNanos,
            long tcpAcceptAtNanos,
            long recvNanos,
            Map<String, Long> stages,
            String error) {
    }

    public static void main(String[] args) {
        Options options;
        try {
            options = parseOptions(args);
        } catch (RuntimeException e) {
            System.out.println("PROBE_CONFIG_ERROR " + e.getMessage());
            System.exit(1);
            return;
        }
        System.out.printf(Locale.ROOT,
                "PROBE_CONFIG gateway=%s:%d ws=%s user=%d symbol=%d side=%s type=%s "
                        + "price=%d qty=%d amount=%d warmup=%d orders=%d expectStatus=%s%n",
                options.host(), options.port(), options.ws(), options.userId(),
                options.symbolId(), options.side(), options.orderType(),
                options.price(), options.quantity(), options.amount(),
                options.warmup(), options.orders(), options.expectStatus());
        try {
            boolean ok = new OrderNotificationLatencyProbe().run(options);
            System.out.println("PROBE_DONE status=" + (ok ? "OK" : "FAIL"));
            if (!ok) {
                System.exit(2);
            }
        } catch (Throwable t) {
            System.out.println("PROBE_FAIL " + t);
            t.printStackTrace(System.out);
            System.exit(1);
        }
    }

    private boolean run(Options options) throws Exception {
        HttpClient http = HttpClient.newBuilder()
                .connectTimeout(Duration.ofMillis(options.timeoutMillis()))
                .proxy(HttpClient.Builder.NO_PROXY)
                .build();
        NotificationListener listener = new NotificationListener();
        WebSocket webSocket = http.newWebSocketBuilder()
                .connectTimeout(Duration.ofMillis(options.timeoutMillis()))
                .buildAsync(URI.create(options.ws()), listener)
                .get(options.timeoutMillis(), TimeUnit.MILLISECONDS);
        try (Socket socket = new Socket()) {
            socket.connect(new InetSocketAddress(options.host(), options.port()), 5_000);
            socket.setTcpNoDelay(true);
            socket.setSoTimeout((int) Math.min(Integer.MAX_VALUE, options.timeoutMillis()));
            OutputStream out = socket.getOutputStream();
            DataInputStream in = new DataInputStream(
                    new BufferedInputStream(socket.getInputStream()));

            String subscribe = "{\"action\":\"subscribeUser\",\"userId\":"
                    + options.userId() + "}";
            webSocket.sendText(subscribe, true)
                    .get(options.timeoutMillis(), TimeUnit.MILLISECONDS);
            listener.awaitSubscribed(options.timeoutMillis());
            System.out.printf(Locale.ROOT, "WS_SUBSCRIBED userId=%d ws=%s%n",
                    options.userId(), options.ws());

            List<Sample> samples = new ArrayList<>();
            int total = options.warmup() + options.orders();
            for (int i = 1; i <= total; i++) {
                boolean warmup = i <= options.warmup();
                String phase = warmup ? "warmup" : "measured";
                Sample sample = sendOne(options, out, in, listener, i, phase);
                samples.add(sample);
                printSample(sample);
            }
            printSummary(samples, options);
            writeCsvIfRequested(options, samples);
            long bad = samples.stream()
                    .filter(s -> "measured".equals(s.phase()))
                    .filter(s -> s.error() != null && !s.error().isEmpty())
                    .count();
            long timeout = samples.stream()
                    .filter(s -> "measured".equals(s.phase()))
                    .filter(s -> "TIMEOUT".equals(s.status()))
                    .count();
            System.out.printf(Locale.ROOT,
                    "PROBE_VERDICT measured=%d errors=%d timeouts=%d%n",
                    options.orders(), bad, timeout);
            return bad == 0L;
        } finally {
            try {
                webSocket.sendClose(WebSocket.NORMAL_CLOSURE, "probe done")
                        .get(1, TimeUnit.SECONDS);
            } catch (RuntimeException | java.util.concurrent.TimeoutException ignored) {
                webSocket.abort();
            }
        }
    }

    private Sample sendOne(
            Options options,
            OutputStream out,
            DataInputStream in,
            NotificationListener listener,
            int seq,
            String phase) throws Exception {
        String clientOrderId = "notify-lat-" + options.tag() + "-" + seq;
        OrderRequest request = new OrderRequest(
                0L,
                options.userId(),
                options.symbolId(),
                options.side().code(),
                options.orderType().code(),
                options.price(),
                options.quantity(),
                clientOrderId,
                System.currentTimeMillis(),
                options.amount());
        byte[] frame = GatewayFrames.frame(
                GatewayFrames.TYPE_NEW_ORDER, GatewayFrames.encodeNewOrder(request));

        long sendNanos = System.nanoTime();
        out.write(frame);
        out.flush();
        Response response = readFrame(in);
        long tcpAcceptAtNanos = System.nanoTime();
        long tcpAcceptNanos = tcpAcceptAtNanos - sendNanos;

        if (response.type() == GatewayFrames.TYPE_ORDER_REJECTED) {
            OrderRejectedDecoder rejected = decodeRejected(response.payload());
            return new Sample(
                    seq, phase, rejected.orderId(), "GATEWAY_REJECTED",
                    String.valueOf(rejected.reason()), tcpAcceptNanos, -1L,
                    -1L, -1L, -1L, -1L, -1L, -1L,
                    sendNanos, tcpAcceptAtNanos, -1L, Map.of(), "gateway rejected");
        }
        if (response.type() != GatewayFrames.TYPE_ORDER_ACCEPTED) {
            return new Sample(
                    seq, phase, -1L, "TCP_ERROR", "TYPE_" + response.type(),
                    tcpAcceptNanos, -1L, -1L, -1L, -1L, -1L, -1L, -1L,
                    sendNanos, tcpAcceptAtNanos, -1L, Map.of(),
                    "unexpected gateway response type " + response.type());
        }
        OrderAcceptedDecoder accepted = decodeAccepted(response.payload());
        long orderId = accepted.orderId();

        // Gateway 不再返回系统 orderId；按用户 clientOrderId 对标异步委托通知。
        Notification notification = listener.awaitNotification(
                clientOrderId, options.expectStatus(), options.timeoutMillis());
        if (notification == null) {
            return new Sample(
                    seq, phase, orderId, "TIMEOUT", "",
                    tcpAcceptNanos, -1L, -1L, -1L, -1L, -1L, -1L, -1L,
                    sendNanos, tcpAcceptAtNanos, -1L, Map.of(),
                    "no orderNotification within " + options.timeoutMillis() + "ms");
        }
        orderId = notification.orderId();
        long latencyNanos = Math.max(0L, notification.receivedNanos() - sendNanos);
        return new Sample(
                seq, phase, orderId, notification.status(), notification.reason(),
                tcpAcceptNanos, latencyNanos,
                notification.latencyMicros(),
                notification.updateLatencyMicros(),
                notification.notifyLatencyMicros(),
                notification.submittedAtMicros(),
                notification.updatedAtMicros(),
                notification.notifiedAtMicros(),
                sendNanos, tcpAcceptAtNanos, notification.receivedNanos(),
                notification.stages(),
                null);
    }

    private static void printSample(Sample s) {
        if (s.notifyLatencyNanos() < 0L) {
            System.out.printf(Locale.ROOT,
                    "ORDER seq=%d phase=%s orderId=%d status=%s reason=%s tcpAcceptMs=%.3f "
                            + "wsNotifyMs=- error=%s%n",
                    s.seq(), s.phase(), s.orderId(), s.status(),
                    s.reason() == null || s.reason().isEmpty() ? "-" : s.reason(),
                    s.tcpAcceptNanos() / 1_000_000.0,
                    s.error() == null ? "-" : s.error());
            return;
        }
        System.out.printf(Locale.ROOT,
                "ORDER seq=%d phase=%s orderId=%d status=%s reason=%s tcpAcceptMs=%.3f "
                        + "wsNotifyMs=%.3f serverLatencyUs=%d updateLatencyUs=%d "
                        + "notifyLatencyUs=%d submittedAtMicros=%d updatedAtMicros=%d "
                        + "notifiedAtMicros=%d%n",
                s.seq(), s.phase(), s.orderId(), s.status(),
                s.reason() == null || s.reason().isEmpty() ? "-" : s.reason(),
                s.tcpAcceptNanos() / 1_000_000.0,
                s.notifyLatencyNanos() / 1_000_000.0,
                s.serverLatencyMicros(), s.updateLatencyMicros(), s.notifyLatencyMicros(),
                s.submittedAtMicros(), s.updatedAtMicros(), s.notifiedAtMicros());
    }

    private static void printSummary(List<Sample> samples, Options options) {
        List<Sample> measured = samples.stream()
                .filter(s -> "measured".equals(s.phase()))
                .toList();
        Map<String, List<Sample>> byStatus = new LinkedHashMap<>();
        for (Sample sample : measured) {
            byStatus.computeIfAbsent(sample.status(), ignored -> new ArrayList<>()).add(sample);
        }
        System.out.println();
        System.out.printf(Locale.ROOT,
                "SUMMARY measured=%d warmup=%d expectedStatus=%s statuses=%s%n",
                measured.size(), options.warmup(), options.expectStatus(),
                byStatus.keySet());
        printLatencyGroup("ALL", measured);
        for (Map.Entry<String, List<Sample>> entry : byStatus.entrySet()) {
            printLatencyGroup(entry.getKey(), entry.getValue());
        }
        printStageSummary("ALL", measured);
    }

    /** 输出各分段耗时的聚合（毫秒）：单独看每一段的最小/均值/分位/最大值。 */
    private static void printStageSummary(String label, List<Sample> samples) {
        for (Segment segment : SEGMENTS) {
            double[] values = samples.stream()
                    .mapToLong(sample -> segmentNanos(sample, segment))
                    .filter(nanos -> nanos >= 0L)
                    .mapToDouble(nanos -> nanos / 1_000_000.0)
                    .sorted()
                    .toArray();
            if (values.length == 0) {
                continue;
            }
            double sum = Arrays.stream(values).sum();
            System.out.printf(Locale.ROOT,
                    "STAGE_GROUP status=%s segment=%s n=%d min=%.3f avg=%.3f p50=%.3f "
                            + "p90=%.3f p99=%.3f max=%.3f%n",
                    label, segment.name(), values.length,
                    values[0], sum / values.length,
                    percentile(values, 50), percentile(values, 90),
                    percentile(values, 99), values[values.length - 1]);
        }
    }

    private static Long endpointNanos(Sample sample, String key) {
        if (CLIENT_SEND.equals(key)) {
            return sample.sendNanos() > 0L ? sample.sendNanos() : null;
        }
        if (CLIENT_TCP_ACCEPT.equals(key)) {
            return sample.tcpAcceptAtNanos() > 0L ? sample.tcpAcceptAtNanos() : null;
        }
        if (CLIENT_RECV.equals(key)) {
            return sample.recvNanos() > 0L ? sample.recvNanos() : null;
        }
        Long value = sample.stages().get(key);
        return value == null || value <= 0L ? null : value;
    }

    /** 两节点之间的耗时（单调纳秒）；任一节点缺失或顺序异常返回 -1。 */
    private static long segmentNanos(Sample sample, Segment segment) {
        Long from = endpointNanos(sample, segment.from());
        Long to = endpointNanos(sample, segment.to());
        if (from == null || to == null) {
            return -1L;
        }
        long delta = to - from;
        return delta >= 0L ? delta : -1L;
    }

    /** 输出某一状态分组的客户端延迟（下单 TCP 写帧 → WS 收到通知，毫秒）与服务端延迟。 */
    private static void printLatencyGroup(String label, List<Sample> samples) {
        List<Sample> ok = samples.stream()
                .filter(s -> s.notifyLatencyNanos() >= 0L)
                .toList();
        if (ok.isEmpty()) {
            System.out.printf(Locale.ROOT,
                    "LATENCY_GROUP status=%s n=%d clientNotifyMs=n/a serverLatencyUs=n/a%n",
                    label, samples.size());
            return;
        }
        double[] clientMs = ok.stream()
                .mapToDouble(s -> s.notifyLatencyNanos() / 1_000_000.0)
                .sorted()
                .toArray();
        double[] serverUs = ok.stream()
                .filter(s -> s.serverLatencyMicros() >= 0L)
                .mapToDouble(Sample::serverLatencyMicros)
                .sorted()
                .toArray();
        double clientSum = Arrays.stream(clientMs).sum();
        String serverText = serverUs.length == 0
                ? "n/a"
                : String.format(Locale.ROOT,
                        "avg=%.1f p50=%.1f p90=%.1f p99=%.1f max=%.1f",
                        Arrays.stream(serverUs).average().orElse(0.0),
                        percentile(serverUs, 50),
                        percentile(serverUs, 90),
                        percentile(serverUs, 99),
                        serverUs[serverUs.length - 1]);
        System.out.printf(Locale.ROOT,
                "LATENCY_GROUP status=%s n=%d clientNotifyMs min=%.3f avg=%.3f p50=%.3f "
                        + "p90=%.3f p95=%.3f p99=%.3f max=%.3f serverLatencyUs{%s}%n",
                label, ok.size(),
                clientMs[0],
                clientSum / clientMs.length,
                percentile(clientMs, 50),
                percentile(clientMs, 90),
                percentile(clientMs, 95),
                percentile(clientMs, 99),
                clientMs[clientMs.length - 1],
                serverText);
    }

    private static double percentile(double[] sorted, double percentile) {
        if (sorted.length == 0) {
            return 0.0;
        }
        int index = (int) Math.ceil(percentile / 100.0 * sorted.length) - 1;
        index = Math.max(0, Math.min(sorted.length - 1, index));
        return sorted[index];
    }

    private static void writeCsvIfRequested(Options options, List<Sample> samples)
            throws Exception {
        if (options.csvPath() == null || options.csvPath().isBlank()) {
            return;
        }
        StringBuilder sb = new StringBuilder(
                "seq,phase,userId,symbolId,side,orderType,price,quantity,orderId,status,reason,"
                        + "tcp_accept_ms,ws_notify_ms,server_latency_us,update_latency_us,"
                        + "notify_latency_us,submitted_at_micros,updated_at_micros,"
                        + "notified_at_micros,error");
        for (Segment segment : SEGMENTS) {
            sb.append(",seg_").append(segment.name()).append("_ms");
        }
        sb.append('\n');
        for (Sample s : samples) {
            sb.append(s.seq()).append(',')
                    .append(s.phase()).append(',')
                    .append(options.userId()).append(',')
                    .append(options.symbolId()).append(',')
                    .append(options.side()).append(',')
                    .append(options.orderType()).append(',')
                    .append(options.price()).append(',')
                    .append(options.quantity()).append(',')
                    .append(s.orderId()).append(',')
                    .append(csv(s.status())).append(',')
                    .append(csv(s.reason())).append(',')
                    .append(fmt(s.tcpAcceptNanos() < 0L ? -1L : s.tcpAcceptNanos() / 1_000_000.0))
                    .append(',')
                    .append(fmt(s.notifyLatencyNanos() < 0L
                            ? -1L : s.notifyLatencyNanos() / 1_000_000.0))
                    .append(',')
                    .append(s.serverLatencyMicros()).append(',')
                    .append(s.updateLatencyMicros()).append(',')
                    .append(s.notifyLatencyMicros()).append(',')
                    .append(s.submittedAtMicros()).append(',')
                    .append(s.updatedAtMicros()).append(',')
                    .append(s.notifiedAtMicros()).append(',')
                    .append(csv(s.error()));
            for (Segment segment : SEGMENTS) {
                long nanos = segmentNanos(s, segment);
                sb.append(',').append(nanos < 0L ? "-1" : fmt(nanos / 1_000_000.0));
            }
            sb.append('\n');
        }
        Path csv = Path.of(options.csvPath());
        if (csv.getParent() != null) {
            Files.createDirectories(csv.getParent());
        }
        Files.writeString(csv, sb.toString(), StandardCharsets.UTF_8);
        System.out.println("CSV=" + csv.toAbsolutePath());
    }

    private static String fmt(double value) {
        return String.format(Locale.ROOT, "%.3f", value);
    }

    private static String csv(String value) {
        if (value == null) {
            return "";
        }
        if (value.indexOf(',') < 0 && value.indexOf('"') < 0
                && value.indexOf('\n') < 0) {
            return value;
        }
        return "\"" + value.replace("\"", "\"\"") + "\"";
    }

    private static Response readFrame(DataInputStream in) throws Exception {
        int length = in.readInt();
        if (length < 2 || length > MAX_FRAME) {
            throw new IllegalStateException("invalid gateway frame length: " + length);
        }
        short type = in.readShort();
        byte[] payload = new byte[length - 2];
        in.readFully(payload);
        return new Response(type, payload);
    }

    private static OrderAcceptedDecoder decodeAccepted(byte[] payload) {
        UnsafeBuffer buffer = new UnsafeBuffer(payload);
        MessageHeaderDecoder header = new MessageHeaderDecoder().wrap(buffer, 0);
        return new OrderAcceptedDecoder().wrap(
                buffer, MessageHeaderDecoder.ENCODED_LENGTH,
                header.blockLength(), header.version());
    }

    private static OrderRejectedDecoder decodeRejected(byte[] payload) {
        UnsafeBuffer buffer = new UnsafeBuffer(payload);
        MessageHeaderDecoder header = new MessageHeaderDecoder().wrap(buffer, 0);
        return new OrderRejectedDecoder().wrap(
                buffer, MessageHeaderDecoder.ENCODED_LENGTH,
                header.blockLength(), header.version());
    }

    private static Options parseOptions(String[] args) {
        Map<String, String> opts = new HashMap<>();
        for (String arg : args) {
            if (arg.startsWith("--")) {
                int eq = arg.indexOf('=');
                if (eq > 0) {
                    opts.put(arg.substring(2, eq), arg.substring(eq + 1));
                }
            }
        }
        String host = opts.getOrDefault("host", "127.0.0.1");
        int port = Integer.parseInt(opts.getOrDefault("port", "9090"));
        String wsHost = opts.getOrDefault("ws-host", "127.0.0.1");
        int wsPort = Integer.parseInt(opts.getOrDefault("ws-port", "9108"));
        String wsPath = opts.getOrDefault("ws-path", "/ws/orderbook");
        String ws = opts.getOrDefault("ws", "ws://" + wsHost + ":" + wsPort + wsPath);
        long userId = Long.parseLong(opts.getOrDefault("user", "101"));
        int symbolId = Integer.parseInt(opts.getOrDefault("symbol", "1"));
        Side side = parseSide(opts.getOrDefault("side", "BUY"));
        OrderType orderType = parseOrderType(opts.getOrDefault("type", "LIMIT"));
        long price = Long.parseLong(opts.getOrDefault("price", "100"));
        long quantity = Long.parseLong(opts.getOrDefault("qty", "1"));
        long amount = Long.parseLong(opts.getOrDefault("amount", "0"));
        int warmup = Integer.parseInt(opts.getOrDefault("warmup", "5"));
        int orders = Integer.parseInt(opts.getOrDefault("orders", "30"));
        long timeoutMillis = Long.parseLong(opts.getOrDefault("timeout-ms", "8000"));
        String expectStatus = opts.getOrDefault("expect-status", "ANY")
                .trim().toUpperCase(Locale.ROOT);
        String csvPath = opts.getOrDefault("csv", "");
        String tag = opts.getOrDefault("tag", Long.toString(System.currentTimeMillis()));
        if (warmup < 0 || orders <= 0) {
            throw new IllegalArgumentException("warmup must be >= 0 and orders must be > 0");
        }
        if (timeoutMillis <= 0 || port <= 0 || wsPort <= 0) {
            throw new IllegalArgumentException("timeout-ms/port/ws-port must be > 0");
        }
        return new Options(host, port, ws, userId, symbolId, side, orderType,
                price, quantity, amount, warmup, orders, timeoutMillis,
                expectStatus, csvPath, tag);
    }

    private static Side parseSide(String raw) {
        try {
            return Side.valueOf(raw.trim().toUpperCase(Locale.ROOT));
        } catch (IllegalArgumentException e) {
            throw new IllegalArgumentException("invalid side: " + raw + " (BUY|SELL)");
        }
    }

    private static OrderType parseOrderType(String raw) {
        try {
            return OrderType.valueOf(raw.trim().toUpperCase(Locale.ROOT));
        } catch (IllegalArgumentException e) {
            throw new IllegalArgumentException("invalid type: " + raw + " (LIMIT|MARKET)");
        }
    }

    /** WebSocket 用户委托通知订阅监听器：按 clientOrderId/orderId 缓存通知并支持按期望状态等待。 */
    private static final class NotificationListener implements WebSocket.Listener {

        private final Object lock = new Object();
        private final Map<Long, List<Notification>> byOrder = new ConcurrentHashMap<>();
        private final Map<String, List<Notification>> byClientOrder = new ConcurrentHashMap<>();
        private final AtomicReference<Throwable> subscribeError = new AtomicReference<>();
        private final java.util.concurrent.CompletableFuture<Void> subscribed =
                new java.util.concurrent.CompletableFuture<>();
        private final StringBuilder partial = new StringBuilder();

        @Override
        public void onOpen(WebSocket webSocket) {
            webSocket.request(1);
        }

        @Override
        public CompletionStage<?> onText(WebSocket webSocket, CharSequence data, boolean last) {
            partial.append(data);
            if (last) {
                long receivedNanos = System.nanoTime();
                String text = partial.toString();
                partial.setLength(0);
                handleMessage(text, receivedNanos);
            }
            webSocket.request(1);
            return null;
        }

        @Override
        public CompletionStage<?> onClose(WebSocket webSocket, int statusCode, String reason) {
            if (!subscribed.isDone()) {
                subscribed.completeExceptionally(new IllegalStateException(
                        "websocket closed before subscribe receipt: " + statusCode + " " + reason));
            }
            return WebSocket.Listener.super.onClose(webSocket, statusCode, reason);
        }

        @Override
        public void onError(WebSocket webSocket, Throwable error) {
            subscribeError.set(error);
            if (!subscribed.isDone()) {
                subscribed.completeExceptionally(error);
            }
        }

        void awaitSubscribed(long timeoutMillis) throws Exception {
            subscribed.get(timeoutMillis, TimeUnit.MILLISECONDS);
        }

        Notification awaitNotification(
                String clientOrderId, String expectStatus, long timeoutMillis)
                throws InterruptedException {
            long deadline = System.nanoTime() + timeoutMillis * 1_000_000L;
            synchronized (lock) {
                while (true) {
                    List<Notification> list = byClientOrder.get(clientOrderId);
                    if (list != null) {
                        for (Notification notification : list) {
                            if ("ANY".equals(expectStatus)
                                    || expectStatus.equals(notification.status())) {
                                return notification;
                            }
                        }
                    }
                    long remaining = deadline - System.nanoTime();
                    if (remaining <= 0L) {
                        return null;
                    }
                    lock.wait(remaining / 1_000_000L, (int) (remaining % 1_000_000L));
                }
            }
        }

        private void handleMessage(String text, long receivedNanos) {
            JsonNode node;
            try {
                node = MAPPER.readTree(text);
            } catch (RuntimeException e) {
                return;
            }
            if (node == null) {
                return;
            }
            String type = text(node, "type");
            if ("userSubscribed".equals(type)) {
                subscribed.complete(null);
                return;
            }
            if ("error".equals(type)) {
                String reason = text(node, "reason");
                subscribeError.set(new IllegalStateException("websocket error: " + reason));
                if (!subscribed.isDone()) {
                    subscribed.completeExceptionally(
                            new IllegalStateException("websocket error: " + reason));
                }
                return;
            }
            if (!"orderNotification".equals(type)) {
                return;
            }
            JsonNode orderIdNode = node.get("orderId");
            if (orderIdNode == null || orderIdNode.isNull()) {
                return;
            }
            Notification notification = new Notification(
                    receivedNanos,
                    orderIdNode.asLong(),
                    text(node, "clientOrderId"),
                    text(node, "status"),
                    text(node, "reason"),
                    number(node, "latencyMicros"),
                    number(node, "updateLatencyMicros"),
                    number(node, "notifyLatencyMicros"),
                    number(node, "submittedAtMicros"),
                    number(node, "updatedAtMicros"),
                    number(node, "notifiedAtMicros"),
                    text(node, "submittedAt"),
                    text(node, "updatedAt"),
                    text(node, "notifiedAt"),
                    stages(node));
            synchronized (lock) {
                byOrder.computeIfAbsent(notification.orderId(), ignored -> new ArrayList<>())
                        .add(notification);
                if (notification.clientOrderId() != null
                        && !notification.clientOrderId().isEmpty()) {
                    byClientOrder.computeIfAbsent(
                                    notification.clientOrderId(), ignored -> new ArrayList<>())
                            .add(notification);
                }
                lock.notifyAll();
            }
        }

        private static String text(JsonNode node, String field) {
            JsonNode value = node.get(field);
            return value == null || value.isNull() ? null : value.asText();
        }

        /** 解析下单链路分段埋点：{@code stages} 对象中 key → 单调纳秒时间戳。 */
        private static Map<String, Long> stages(JsonNode node) {
            JsonNode stagesNode = node.get("stages");
            if (stagesNode == null || stagesNode.isNull()) {
                return Map.of();
            }
            Map<String, Long> stages = new LinkedHashMap<>();
            for (String key : STAGE_KEYS) {
                JsonNode value = stagesNode.get(key);
                if (value != null && !value.isNull()) {
                    long nanos = value.asLong();
                    if (nanos > 0L) {
                        stages.put(key, nanos);
                    }
                }
            }
            return stages.isEmpty() ? Map.of() : stages;
        }

        private static long number(JsonNode node, String field) {
            JsonNode value = node.get(field);
            return value == null || value.isNull() ? -1L : value.asLong();
        }
    }
}
