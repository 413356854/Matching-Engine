package com.exchange.admin.service;

import com.exchange.admin.web.AdminDtos;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

/**
 * admin 的 Aeron 队列记录数监控聚合：查询 WAL/Gateway/Order/Account 四个服务的
 * {@code /queues} 端点，汇总新队列排布（Order/Account WAL 队列 + 2+2 Slot 队列）的记录数。
 *
 * <p>各服务通过 {@code QueueMetricsRegistry} 暴露：
 * {@code {"queues":[{"name":"...","size":N,"capacity":C,"utilization":U}]}}；
 * 本服务把 {@code size} 映射为 {@code records}（水位线指标同样以当前读数值进入
 * {@code records}，允许为负），并在某个服务不可达时返回
 * {@code reachable=false + error}，不影响其他服务的查询结果。</p>
 *
 * <p>返回前按主链下单流程对队列排序（Gateway → Order Submit / Order WAL →
 * Order Slot → Account Freeze/Settle WAL → Account WAL → Account Slot →
 * 水位线 → 结果/历史 → 诊断），与前端 {@code QUEUE_FLOW_ORDER} 保持一致。</p>
 */
@Service
public class QueueMonitorService {

    private static final Pattern QUEUE_ENTRY = Pattern.compile(
            "\"name\"\\s*:\\s*\"((?:\\\\.|[^\"\\\\])*)\"\\s*,"
                    + "\\s*\"size\"\\s*:\\s*(-?\\d+)\\s*,"
                    + "\\s*\"capacity\"\\s*:\\s*(-?\\d+)\\s*,"
                    + "\\s*\"utilization\"\\s*:\\s*(-?(?:\\d+(?:\\.\\d*)?|\\.\\d+)(?:[eE][+-]?\\d+)?)");

    /** 主链下单流程的队列排序（与 admin 页面 app.js 的 QUEUE_FLOW_ORDER 保持一致）。 */
    private static final List<Pattern> QUEUE_FLOW_ORDER = List.of(
            Pattern.compile("^gateway-batch-http-queue$"),
            Pattern.compile("^gateway-batch-http-active$"),
            Pattern.compile("^order-submit-wal-aeron$"),
            Pattern.compile("^order-freeze-ack-wal-aeron$"),
            Pattern.compile("^wal-order-queue-records$"),
            Pattern.compile("^wal-order-slot-\\d+-ring$"),
            Pattern.compile("^wal-order-slot-\\d+-writer-pending-records$"),
            Pattern.compile("^wal-order-slot-\\d+-records$"),
            Pattern.compile("^wal-order-queue-persisted-records$"),
            Pattern.compile("^wal-order-queue-distributed-records$"),
            Pattern.compile("^order-insert-slot-\\d+-aeron$"),
            Pattern.compile("^order-update-slot-\\d+-aeron$"),
            Pattern.compile("^order-slot-\\d+-consumed-records$"),
            Pattern.compile("^order-slot-\\d+-freeze-pending$"),
            Pattern.compile("^account-freeze-wal-aeron$"),
            Pattern.compile("^account-settle-wal-aeron$"),
            Pattern.compile("^wal-account-queue-records$"),
            Pattern.compile("^wal-account-slot-\\d+-ring$"),
            Pattern.compile("^wal-account-slot-\\d+-writer-pending-records$"),
            Pattern.compile("^wal-account-slot-\\d+-records$"),
            Pattern.compile("^wal-account-queue-persisted-records$"),
            Pattern.compile("^wal-account-queue-distributed-records$"),
            Pattern.compile("^account-slot-\\d+-aeron$"),
            Pattern.compile("^account-slot-\\d+-consumed-records$"),
            Pattern.compile("^wal-account-slot-\\d+-aeron$"),
            Pattern.compile("^wal-freeze-ack-watermark-records$"),
            Pattern.compile("^wal-freeze-watermark-records$"),
            Pattern.compile("^wal-settle-watermark-records$"),
            Pattern.compile("^account-funds-flow-aeron$"),
            Pattern.compile("^order-result-\\d+-aeron$"),
            Pattern.compile("^order-slot-\\d+-history-aeron$"),
            Pattern.compile("^order-slot-\\d+-trade-aeron$"),
            Pattern.compile("^marketdata-tick-aeron$"),
            Pattern.compile("^history-questdb$"),
            Pattern.compile("^history-kafka$"),
            Pattern.compile("^wal-errors$"),
            Pattern.compile("^wal-\\d+$"),
            Pattern.compile("^order-matching-.+$"),
            Pattern.compile("^account-slot-\\d+$"));

    private static final Comparator<AdminDtos.QueueRecordView> FLOW_ORDER =
            Comparator.comparingInt(
                            (AdminDtos.QueueRecordView record) -> flowRank(record.name()))
                    .thenComparing(AdminDtos.QueueRecordView::name);

    /** 监控来源：服务名 + 基础地址（例如 http://127.0.0.1:9104）。 */
    public record Source(String service, String url) {
    }

    private final boolean enabled;
    private final List<Source> sources;
    private final long timeoutMillis;
    private final HttpClient http;

    @Autowired
    public QueueMonitorService(
            @Value("${exchange.admin.queue-monitor.enabled:true}") boolean enabled,
            @Value("${exchange.admin.queue-monitor.wal-url:http://127.0.0.1:9104}") String walUrl,
            @Value("${exchange.admin.queue-monitor.gateway-url:http://127.0.0.1:9101}")
                    String gatewayUrl,
            @Value("${exchange.admin.queue-monitor.order-url:http://127.0.0.1:9102}")
                    String orderUrl,
            @Value("${exchange.admin.queue-monitor.account-url:http://127.0.0.1:9103}")
                    String accountUrl,
            @Value("${exchange.admin.queue-monitor.timeout-ms:800}") long timeoutMillis) {
        this(
                enabled,
                List.of(
                        new Source("wal", walUrl),
                        new Source("gateway", gatewayUrl),
                        new Source("order", orderUrl),
                        new Source("account", accountUrl)),
                timeoutMillis);
    }

    public QueueMonitorService(
            boolean enabled, List<Source> sources, long timeoutMillis) {
        this.enabled = enabled;
        this.sources = sources == null ? List.of() : List.copyOf(sources);
        this.timeoutMillis = Math.max(1L, timeoutMillis);
        this.http = HttpClient.newBuilder()
                .connectTimeout(Duration.ofMillis(this.timeoutMillis))
                // 各核心服务监控端点在本地回环，显式直连，避免全局系统代理设置影响
                .proxy(HttpClient.Builder.NO_PROXY)
                .build();
    }

    /** 聚合查询所有服务的队列记录数。 */
    public AdminDtos.QueueMonitorView snapshot() {
        String timestamp = Instant.now().toString();
        if (!enabled) {
            return new AdminDtos.QueueMonitorView(false, timestamp, List.of());
        }
        List<AdminDtos.QueueSourceView> views = new ArrayList<>(sources.size());
        for (Source source : sources) {
            views.add(query(source));
        }
        return new AdminDtos.QueueMonitorView(true, timestamp, views);
    }

    private AdminDtos.QueueSourceView query(Source source) {
        if (source.url() == null || source.url().isBlank()) {
            return new AdminDtos.QueueSourceView(
                    source.service(), "", false, "未配置监控地址", List.of());
        }
        String base = source.url().trim();
        while (base.endsWith("/")) {
            base = base.substring(0, base.length() - 1);
        }
        String url = base + "/queues";
        try {
            HttpRequest request = HttpRequest.newBuilder(URI.create(url))
                    .timeout(Duration.ofMillis(timeoutMillis))
                    .header("Accept", "application/json")
                    .GET()
                    .build();
            HttpResponse<String> response = http.send(
                    request, HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
            if (response.statusCode() / 100 != 2) {
                return new AdminDtos.QueueSourceView(
                        source.service(), base, false,
                        "HTTP " + response.statusCode(), List.of());
            }
            return new AdminDtos.QueueSourceView(
                    source.service(), base, true, null, parseQueues(response.body()));
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return new AdminDtos.QueueSourceView(
                    source.service(), base, false, "查询被中断", List.of());
        } catch (Exception e) {
            String message = e.getClass().getSimpleName()
                    + (e.getMessage() == null ? "" : ": " + e.getMessage());
            return new AdminDtos.QueueSourceView(
                    source.service(), base, false, message, List.of());
        }
    }

    /** 解析各服务 {@code /queues} 返回的 {@code {"queues":[...]}} JSON。 */
    static List<AdminDtos.QueueRecordView> parseQueues(String body) {
        List<AdminDtos.QueueRecordView> result = new ArrayList<>();
        if (body == null || body.isBlank()) {
            return result;
        }
        Matcher matcher = QUEUE_ENTRY.matcher(body);
        while (matcher.find()) {
            String name = unescape(matcher.group(1));
            long records;
            int capacity;
            double utilization;
            try {
                records = Long.parseLong(matcher.group(2));
                capacity = Integer.parseInt(matcher.group(3));
                utilization = Double.parseDouble(matcher.group(4));
            } catch (NumberFormatException e) {
                continue;
            }
            result.add(new AdminDtos.QueueRecordView(name, records, capacity, utilization));
        }
        result.sort(FLOW_ORDER);
        return result;
    }

    /** 队列在下单流程中的排序位次；未收录的队列排在末尾并按名称排序。 */
    static int flowRank(String name) {
        if (name == null) {
            return QUEUE_FLOW_ORDER.size();
        }
        for (int i = 0; i < QUEUE_FLOW_ORDER.size(); i++) {
            if (QUEUE_FLOW_ORDER.get(i).matcher(name).matches()) {
                return i;
            }
        }
        return QUEUE_FLOW_ORDER.size();
    }

    private static String unescape(String value) {
        return value.replace("\\\"", "\"").replace("\\\\", "\\");
    }
}
