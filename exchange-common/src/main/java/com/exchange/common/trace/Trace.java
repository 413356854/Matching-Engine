package com.exchange.common.trace;

import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.LongAdder;

/**
 * 轻量级分层耗时埋点。
 *
 * <p>一次业务处理用 {@link #root(String)} 或 {@link #rootSampled(String)} 开启根作用域，
 * 内部通过 {@link #open(String)} 递归开启子作用域；同一线程内的嵌套作用域自动形成父子关系，
 * {@link #json()} 汇总每个阶段的调用次数、总耗时、独占耗时、平均耗时和最大耗时。</p>
 *
 * <p>没有根作用域时 {@link #open(String)} 直接返回共享 NOOP，不产生计时/记账开销。
 * 高频路径可使用 {@link #rootSampled(String)} 只对部分消息开启根作用域，减少埋点对被测
 * 系统时序的影响；采样频率由 {@code -Dexchange.trace.sample-every=N} 控制（默认 1，
 * 即全量）。</p>
 *
 * <p>默认关闭，通过 {@code -Dexchange.trace.enabled=true} 开启。</p>
 */
public final class Trace {

    public static final String ENABLED_PROPERTY = "exchange.trace.enabled";
    public static final String SAMPLE_EVERY_PROPERTY = "exchange.trace.sample-every";

    private static volatile boolean enabled =
            Boolean.parseBoolean(System.getProperty(ENABLED_PROPERTY, "false"));
    private static volatile int sampleEvery = readSampleEvery();
    private static final ConcurrentHashMap<String, Metric> METRICS = new ConcurrentHashMap<>();
    private static final ThreadLocal<ThreadState> STATE =
            ThreadLocal.withInitial(ThreadState::new);

    private Trace() {
    }

    public static boolean enabled() {
        return enabled;
    }

    /** 每多少个根作用域采样一个；1 表示全量。 */
    public static int sampleEvery() {
        return sampleEvery;
    }

    /** 当前线程是否处于已开启（且被采样）的根作用域内。 */
    public static boolean isActive() {
        return enabled && STATE.get().active;
    }

    /**
     * 开启一个必定记录（若 Trace 已启用）的根作用域。根作用域之间不能嵌套；
     * 若当前线程已有根作用域则退化为普通子作用域。
     */
    public static TraceScope root(String stage) {
        if (!enabled) {
            return TraceScope.NOOP;
        }
        requireStage(stage);
        ThreadState state = STATE.get();
        if (state.active) {
            return TraceScope.start(stage);
        }
        state.active = true;
        return TraceScope.startRoot(stage);
    }

    /** 按 {@link #sampleEvery()} 抽样后开启根作用域；未命中时不激活当前线程的埋点上下文。 */
    public static TraceScope rootSampled(String stage) {
        if (!enabled) {
            return TraceScope.NOOP;
        }
        requireStage(stage);
        if (!sample()) {
            return TraceScope.NOOP;
        }
        return root(stage);
    }

    /** 在当前根作用域内开启一个嵌套计时作用域；没有活动根作用域时返回 NOOP。 */
    public static TraceScope open(String stage) {
        if (!enabled || !STATE.get().active) {
            return TraceScope.NOOP;
        }
        requireStage(stage);
        return TraceScope.start(stage);
    }

    /** 记录一次异步阶段的耗时（例如跨队列等待，无法用同线程嵌套作用域覆盖时使用）。 */
    public static void record(String stage, long durationNanos) {
        if (!enabled || durationNanos < 0L || stage == null || stage.isBlank()) {
            return;
        }
        metric(stage).record(durationNanos, durationNanos);
    }

    static boolean sample() {
        int every = sampleEvery;
        if (every <= 1) {
            return true;
        }
        ThreadState state = STATE.get();
        if (++state.sampleCounter >= every) {
            state.sampleCounter = 0;
            return true;
        }
        return false;
    }

    static void deactivateRoot() {
        STATE.get().active = false;
    }

    static void recordScope(String stage, long inclusiveNanos, long exclusiveNanos) {
        if (!enabled) {
            return;
        }
        metric(stage).record(inclusiveNanos, exclusiveNanos);
    }

    private static Metric metric(String stage) {
        Metric metric = METRICS.get(stage);
        if (metric != null) {
            return metric;
        }
        return METRICS.computeIfAbsent(stage, ignored -> new Metric());
    }

    private static void requireStage(String stage) {
        if (stage == null || stage.isBlank()) {
            throw new IllegalArgumentException("stage must not be blank");
        }
    }

    private static int readSampleEvery() {
        try {
            return Math.max(1, Integer.parseInt(
                    System.getProperty(SAMPLE_EVERY_PROPERTY, "1").trim()));
        } catch (NumberFormatException e) {
            return 1;
        }
    }

    /** 供各服务 {@code /trace} 端点输出的快照。 */
    public static String json() {
        List<Map.Entry<String, Metric>> entries = new ArrayList<>(METRICS.entrySet());
        entries.sort(Comparator
                .<Map.Entry<String, Metric>>comparingLong(
                        entry -> entry.getValue().totalInclusive.sum())
                .reversed()
                .thenComparing(Map.Entry::getKey));
        StringBuilder json = new StringBuilder(512);
        json.append("{\"enabled\":").append(enabled)
                .append(",\"sampleEvery\":").append(sampleEvery)
                .append(",\"timestamp\":\"").append(Instant.now()).append("\",\"scopes\":[");
        boolean first = true;
        for (Map.Entry<String, Metric> entry : entries) {
            if (!first) {
                json.append(',');
            }
            first = false;
            Metric metric = entry.getValue();
            long count = metric.count.sum();
            long inclusive = metric.totalInclusive.sum();
            long exclusive = metric.totalExclusive.sum();
            long max = metric.maxInclusive.get();
            json.append("{\"name\":\"").append(escape(entry.getKey())).append("\"")
                    .append(",\"count\":").append(count)
                    .append(",\"totalMs\":").append(ms(inclusive))
                    .append(",\"exclusiveMs\":").append(ms(exclusive))
                    .append(",\"avgMs\":").append(ms(count == 0L ? 0L : inclusive / count))
                    .append(",\"avgExclusiveMs\":")
                    .append(ms(count == 0L ? 0L : exclusive / count))
                    .append(",\"maxMs\":").append(ms(max))
                    .append('}');
        }
        json.append("]}");
        return json.toString();
    }

    private static String ms(long nanos) {
        return String.format(Locale.ROOT, "%.6f", nanos / 1_000_000.0);
    }

    private static String escape(String value) {
        return value.replace("\\", "\\\\").replace("\"", "\\\"");
    }

    static void setEnabledForTests(boolean value) {
        enabled = value;
    }

    static void setSampleEveryForTests(int value) {
        sampleEvery = Math.max(1, value);
    }

    static void resetForTests() {
        METRICS.clear();
        STATE.remove();
    }

    private static final class ThreadState {

        private boolean active;
        private int sampleCounter;
    }

    private static final class Metric {

        private final LongAdder count = new LongAdder();
        private final LongAdder totalInclusive = new LongAdder();
        private final LongAdder totalExclusive = new LongAdder();
        private final AtomicLong maxInclusive = new AtomicLong();

        void record(long inclusiveNanos, long exclusiveNanos) {
            count.increment();
            totalInclusive.add(inclusiveNanos);
            totalExclusive.add(exclusiveNanos);
            long previous = maxInclusive.get();
            while (inclusiveNanos > previous
                    && !maxInclusive.compareAndSet(previous, inclusiveNanos)) {
                previous = maxInclusive.get();
            }
        }
    }
}
