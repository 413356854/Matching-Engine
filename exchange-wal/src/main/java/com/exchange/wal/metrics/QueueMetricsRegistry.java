package com.exchange.wal.metrics;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * 进程内队列指标注册表。各服务把本进程的队列注册进来，`/queues` 端点读取快照。
 *
 * <p>注册表是 WAL 模块提供的最小公共设施；它不启动线程、不持有业务对象。</p>
 */
public final class QueueMetricsRegistry {

    private static final Map<String, QueueMetrics> METRICS = new ConcurrentHashMap<>();

    private QueueMetricsRegistry() {
    }

    public static void register(QueueMetrics metrics) {
        if (metrics == null) {
            return;
        }
        METRICS.put(metrics.name(), metrics);
    }

    public static void unregister(String name) {
        if (name != null) {
            METRICS.remove(name);
        }
    }

    public static List<QueueSnapshot> snapshot() {
        List<QueueSnapshot> result = new ArrayList<>(METRICS.size());
        for (QueueMetrics metrics : METRICS.values()) {
            try {
                long size = metrics.size();
                int capacity = metrics.capacity();
                double utilization = capacity > 0 ? (double) size / capacity : -1.0;
                result.add(new QueueSnapshot(
                        metrics.name(), size, capacity, utilization));
            } catch (RuntimeException e) {
                result.add(new QueueSnapshot(metrics.name(), -1L, -1, -1.0));
            }
        }
        result.sort(Comparator.comparing(QueueSnapshot::name));
        return result;
    }

    /** 供 /queues 端点直接返回的 JSON。 */
    public static String json() {
        StringBuilder json = new StringBuilder(256);
        json.append("{\"queues\":[");
        boolean first = true;
        for (QueueSnapshot queue : snapshot()) {
            if (!first) {
                json.append(',');
            }
            first = false;
            json.append("{\"name\":\"").append(escape(queue.name()))
                    .append("\",\"size\":").append(queue.size())
                    .append(",\"capacity\":").append(queue.capacity())
                    .append(",\"utilization\":");
            if (queue.utilization() < 0.0) {
                json.append("-1");
            } else {
                json.append(String.format(Locale.ROOT, "%.4f", queue.utilization()));
            }
            json.append('}');
        }
        json.append("]}");
        return json.toString();
    }

    /** 测试/关闭时清理；生产进程通常不需要。 */
    public static void clear() {
        METRICS.clear();
    }

    private static String escape(String value) {
        if (value == null) {
            return "";
        }
        return value.replace("\\", "\\\\").replace("\"", "\\\"");
    }
}
