package com.exchange.wal.metrics;

import java.util.function.IntSupplier;
import java.util.function.LongSupplier;

/**
 * 统一队列占用指标。实现方可以是 Disruptor RingBuffer、WAL group-commit 缓冲、
 * Aeron 在途请求表或 HTTP 执行器；WAL 模块只定义接口与注册表，不反向依赖业务模块。
 */
public interface QueueMetrics {

    /** 队列名（同一 JVM 内唯一，建议带模块前缀）。 */
    String name();

    /** 当前积压/占用元素数。 */
    long size();

    /** 容量；无界或未知返回 -1。 */
    int capacity();

    default double utilization() {
        int capacity = capacity();
        return capacity > 0 ? (double) size() / capacity : -1.0;
    }

    static QueueMetrics of(String name, LongSupplier size, IntSupplier capacity) {
        if (name == null || name.isBlank()) {
            throw new IllegalArgumentException("queue name must not be blank");
        }
        return new QueueMetrics() {
            @Override
            public String name() {
                return name;
            }

            @Override
            public long size() {
                return size.getAsLong();
            }

            @Override
            public int capacity() {
                return capacity.getAsInt();
            }
        };
    }
}
