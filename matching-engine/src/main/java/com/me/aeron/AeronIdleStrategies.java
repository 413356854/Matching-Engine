package com.me.aeron;

import org.agrona.concurrent.BackoffIdleStrategy;
import org.agrona.concurrent.BusySpinIdleStrategy;
import org.agrona.concurrent.IdleStrategy;
import org.agrona.concurrent.SleepingIdleStrategy;

/**
 * Aeron poll 线程的 {@link IdleStrategy} 工厂。
 *
 * <p><b>为什么需要它</b>：{@code BackoffIdleStrategy} 默认先自旋 10000 次、再 yield 1000 次，
 * 之后才进入 {@code parkNanos}；而每次 poll 拿到数据都会 {@code reset()} 把状态打回自旋段。
 * 在本机压测（约 30k 单/秒、8 条 stream）下，每条 stream 每 267µs 就有一条消息，
 * poller 几乎**永远停留在自旋段**——等价于每个 poll 线程常驻占满一个核。
 * 8 路 request + 8 路 ack = 16 个自旋线程，在 4 物理核 / 8 逻辑核上与真正做业务、
 * 提交 Kafka 事务的线程抢 CPU，把它们的可用 CPU 压到 40% 左右。
 *
 * <p>本工厂把策略做成配置（{@code app.aeron.idle-strategy}），默认 {@code sleeping}：
 * 空 poll 时按 {@code app.aeron.idle-sleep-nanos}（默认 50µs）park，让出 CPU。
 * 代价是每条消息最多多等一个 sleep 周期（平均半个周期，约 25µs），相对实测 ack p50
 * 200ms 量级可以忽略。
 *
 * <ul>
 *   <li>{@code sleeping}（默认）：{@link SleepingIdleStrategy}，空转时 park，CPU 友好</li>
 *   <li>{@code backoff}：{@link BackoffIdleStrategy}，原行为，自旋→yield→park</li>
 *   <li>{@code busy}：{@link BusySpinIdleStrategy}，纯自旋，只在独占核时使用</li>
 * </ul>
 */
public final class AeronIdleStrategies {

    /** 空 poll 的 park 时长下限；过小会退化成自旋。 */
    private static final long MIN_SLEEP_NANOS = 1_000L;

    /** 空 poll 的 park 时长上限；过大只影响延迟，不影响正确性。 */
    private static final long MAX_SLEEP_NANOS = 10_000_000L;

    private AeronIdleStrategies() {
    }

    /**
     * 按配置创建一个新的 idle 策略；每个 poll 线程必须各自调用一次。
     */
    public static IdleStrategy create(AeronProperties properties) {
        return create(properties.idleStrategy(), properties.idleSleepNanos());
    }

    /**
     * 按原始配置值创建；供 {@link AeronProperties} 的紧凑构造器做启动期校验
     * （紧凑构造器体内实例字段尚未赋值，不能用 {@code create(this)}）。
     *
     * @throws IllegalArgumentException 策略名不受支持，或 sleep 时长越界
     */
    public static IdleStrategy create(String strategy, long sleepNanos) {
        if (strategy == null) {
            throw new IllegalArgumentException("app.aeron.idle-strategy must not be null");
        }
        return switch (strategy.strip().toLowerCase(java.util.Locale.ROOT)) {
            case "sleeping" -> new SleepingIdleStrategy(sleepNanos(sleepNanos));
            case "backoff" -> new BackoffIdleStrategy();
            case "busy", "busyspin" -> BusySpinIdleStrategy.INSTANCE;
            default -> throw new IllegalArgumentException(
                    "unsupported app.aeron.idle-strategy: " + strategy
                            + " (expected sleeping|backoff|busy)");
        };
    }

    private static long sleepNanos(long nanos) {
        if (nanos < MIN_SLEEP_NANOS || nanos > MAX_SLEEP_NANOS) {
            throw new IllegalArgumentException(
                    "app.aeron.idle-sleep-nanos must be in [" + MIN_SLEEP_NANOS + ", "
                            + MAX_SLEEP_NANOS + "]: " + nanos);
        }
        return nanos;
    }
}
