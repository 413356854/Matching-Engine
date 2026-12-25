package com.exchange.transport.aeron;

import org.agrona.concurrent.IdleStrategy;
import org.agrona.concurrent.SleepingIdleStrategy;

/**
 * Aeron 队列轮询统一使用的空闲策略。
 *
 * <p>所有 WAL、Account、Order、Gateway 和 Admin 的 Aeron 队列轮询统一使用
 * {@link SleepingIdleStrategy}(100ns)。不提供其他空闲策略模式或配置项。</p>
 */
public final class AeronIdleStrategies {

    /** 统一空闲策略的 park 时间：100ns。 */
    public static final long SLEEP_PERIOD_NS = 100L;

    private AeronIdleStrategies() {
    }

    public static IdleStrategy create() {
        return new SleepingIdleStrategy(SLEEP_PERIOD_NS);
    }
}
