package com.exchange.common.time;

import java.time.Instant;

/**
 * 高精度系统时钟：所有延迟统计与委托通知时间戳统一使用该时钟。
 *
 * <p>实现为“进程启动时用 {@link Instant#now()} 对锚一次 + {@link System#nanoTime()} 单调推进”：
 * Windows 上 {@code Instant.now()}/{@code currentTimeMillis()} 的实际更新粒度可达毫秒级，
 * 直接用 {@code currentTimeMillis() * 1000} 或 {@code Instant.now()} 无法得到真实的微秒级
 * 时间戳；本类在锚点之后只读取 {@code nanoTime()}，同一进程内时间戳按微秒单调递增，精度只
 * 受 {@code nanoTime()} 分辨率（本机约 100ns）限制。</p>
 *
 * <p>{@link #epochMicros()} 返回与 wall clock 近似对齐的 epoch 微秒（绝对值与真实 UTC 的偏差
 * 不超过启动锚定时壁钟的粒度，通常 &lt; 1~15ms；同一进程内各事件的时间差是精确的）。
 * 同一主机多 JVM 之间如需跨进程延迟，可直接比较各自捕获的 {@link System#nanoTime()}
 * （HotSpot 在同一主机上同源），本类同时保留 {@link #monotonicNanos()}。</p>
 *
 * <p>单进程内纯粹计算耗时优先使用 {@link System#nanoTime()}；本类保留
 * {@link #normalizeEpochMicros(long)} 兼容调用方传入的毫秒/微秒/纳秒时间戳。</p>
 */
public final class HighResClock {

    private static final long NANOS_PER_SECOND = 1_000_000_000L;
    private static final long NANOS_PER_MICRO = 1_000L;
    /**
     * 单调时间戳标记位：Gateway 将 {@code System.nanoTime()} 打上该高位后写入
     * {@code OrderRequest.timestamp}（不修改 WAL 消息线格式），Order 侧据此还原单调时间戳；
     * 无标记的正数按旧 epoch 毫秒/微秒时间戳兼容处理。
     */
    private static final long MONOTONIC_TAG = 1L << 62;

    /** epoch 毫秒下限（约 1973 年），用于识别调用方传入的毫秒时间戳。 */
    private static final long MIN_EPOCH_MILLIS = 100_000_000_000L;
    /** epoch 微秒下限（约 1973 年），用于识别微秒与纳秒时间戳。 */
    private static final long MIN_EPOCH_MICROS = 100_000_000_000_000L;
    /** epoch 纳秒下限（约 1973 年）。 */
    private static final long MIN_EPOCH_NANOS = 100_000_000_000_000_000L;

    private static final long ANCHOR_NANOS;
    private static final long ANCHOR_EPOCH_NANOS;

    static {
        long nanos = System.nanoTime();
        Instant now = Instant.now();
        ANCHOR_NANOS = nanos;
        ANCHOR_EPOCH_NANOS = now.getEpochSecond() * NANOS_PER_SECOND + now.getNano();
    }

    private HighResClock() {
    }

    /** 单调高精度纳秒时钟（同一主机跨进程同源，可用于跨进程耗时计算）。 */
    public static long monotonicNanos() {
        return System.nanoTime();
    }

    /** 当前 epoch 纳秒：启动锚点 + nanoTime 单调推进，真实纳秒/微秒级分辨率。 */
    public static long epochNanos() {
        return epochNanosOf(System.nanoTime());
    }

    /** 把本进程/同主机捕获的 {@code System.nanoTime()} 值换算为 epoch 纳秒。 */
    public static long epochNanosOf(long monotonicNanos) {
        return ANCHOR_EPOCH_NANOS + (monotonicNanos - ANCHOR_NANOS);
    }

    /** 当前 epoch 微秒（高精度，非毫秒截断值，单调递增）。 */
    public static long epochMicros() {
        return epochMicrosOf(System.nanoTime());
    }

    /** 把 {@code System.nanoTime()} 值换算为本进程锚定的 epoch 微秒。 */
    public static long epochMicrosOf(long monotonicNanos) {
        return epochNanosOf(monotonicNanos) / NANOS_PER_MICRO;
    }

    /** 两段 {@code System.nanoTime()} 之间的非负耗时（微秒），同主机跨进程同样适用。 */
    public static long elapsedNanosToMicros(long startNanos, long endNanos) {
        return Math.max(0L, endNanos - startNanos) / NANOS_PER_MICRO;
    }

    /** 给单调时间戳打上高位标记，便于随现有 OrderRequest.timestamp 字段透传且不改变线格式。 */
    public static long tagMonotonicNanos(long monotonicNanos) {
        return MONOTONIC_TAG | (monotonicNanos & ~MONOTONIC_TAG);
    }

    /** 判断 OrderRequest.timestamp 是否为打标后的单调时间戳。 */
    public static boolean isTaggedMonotonic(long taggedTimestamp) {
        return (taggedTimestamp & MONOTONIC_TAG) != 0L;
    }

    /** 去掉标记还原 {@code System.nanoTime()}。 */
    public static long untagMonotonicNanos(long taggedTimestamp) {
        return taggedTimestamp & ~MONOTONIC_TAG;
    }

    /**
     * 把调用方传入的时间戳统一为 epoch 微秒：
     * <ul>
     *   <li>纳秒（>= 1e17）除以 1000；</li>
     *   <li>微秒（>= 1e14）原样返回；</li>
     *   <li>毫秒（>= 1e11）乘以 1000；</li>
     *   <li>其他（占位值/非法值）返回 0，由调用方回退到当前时钟。</li>
     * </ul>
     */
    public static long normalizeEpochMicros(long rawTimestamp) {
        if (rawTimestamp >= MIN_EPOCH_NANOS) {
            return rawTimestamp / NANOS_PER_MICRO;
        }
        if (rawTimestamp >= MIN_EPOCH_MICROS) {
            return rawTimestamp;
        }
        if (rawTimestamp >= MIN_EPOCH_MILLIS) {
            return rawTimestamp * 1_000L;
        }
        return 0L;
    }

    /** epoch 微秒 → Instant（微秒精度）。 */
    public static Instant instantOfMicros(long epochMicros) {
        long seconds = Math.floorDiv(epochMicros, 1_000_000L);
        long micros = Math.floorMod(epochMicros, 1_000_000L);
        return Instant.ofEpochSecond(seconds, micros * 1_000L);
    }

    /** epoch 微秒 → ISO-8601 字符串（保留微秒精度）。 */
    public static String isoOfMicros(long epochMicros) {
        return instantOfMicros(epochMicros).toString();
    }

    /** 非负耗时（微秒）：{@code end - start}，时钟回拨或顺序异常时返回 0。 */
    public static long elapsedMicros(long startMicros, long endMicros) {
        return Math.max(0L, endMicros - startMicros);
    }
}
