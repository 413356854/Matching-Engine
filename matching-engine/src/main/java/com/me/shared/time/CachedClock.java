package com.me.shared.time;

import java.time.Instant;

/**
 * 毫秒粒度的 {@link Instant} 缓存钟。
 *
 * <p>{@link Instant#now()} 每次都会走 JVM 系统时钟（包含一次高精度时间调整），在账户冻结 /
 * 清算、委托创建与成交清算等每命令一次的路径上实测约 0.4~0.9µs。这些时间戳只需要毫秒精度：
 * 事件去重键都带唯一 ID（eventId / tradeId / orderId），同一毫秒内共享 Instant 不影响唯一性。
 *
 * <p>本类把 {@link System#currentTimeMillis()} 的结果缓存为 {@link Instant}，同一毫秒内复用；
 * 缓存槽是一个不可变 {@link Tick}，通过单次 volatile 发布，避免读到半更新的毫秒/Instant 组合。
 * 每秒最多新建约 1000 个 Tick，对分配影响可忽略。
 *
 * <p><b>语义</b>：返回值是当前墙钟毫秒的 {@code Instant}，同一线程内单调不减；精度为 1ms，
 * 比 {@link Instant#now()} 的纳秒精度粗。需要纳秒精度或严格唯一时间戳的场景不要使用本类。
 */
public final class CachedClock {

    private static volatile Tick tick = new Tick(0L, Instant.EPOCH);

    private CachedClock() {
    }

    /** 当前毫秒对应的 {@link Instant}；同一毫秒内多次调用返回同一对象。 */
    public static Instant now() {
        long millis = System.currentTimeMillis();
        Tick current = tick;
        if (millis - current.millis < 1L) {
            return current.instant;
        }
        Instant instant = Instant.ofEpochMilli(millis);
        tick = new Tick(millis, instant);
        return instant;
    }

    /** 当前墙钟毫秒；与 {@link #now()} 同一份缓存。 */
    public static long millis() {
        long millis = System.currentTimeMillis();
        Tick current = tick;
        if (millis - current.millis < 1L) {
            return current.millis;
        }
        tick = new Tick(millis, Instant.ofEpochMilli(millis));
        return millis;
    }

    private record Tick(long millis, Instant instant) {
    }
}
