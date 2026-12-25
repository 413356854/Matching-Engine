package com.exchange.order.slot;

import java.util.Objects;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.LongAdder;

/**
 * 一个 Order Slot 的固定 insert/update 双执行线程及其批次执行计时。
 *
 * <p>拆分后的 {@code order-insert-slot-N} 与 {@code order-update-slot-N} 是两条独立入口流：
 * insert 线程只轮询并处理 insert 队列，update 线程只轮询并处理 update 队列，两者不再按批
 * 等待对方。线程名固定为 {@code order-slot-<slot>-insert/update}，启动后复用至关闭。</p>
 *
 * <p>每条线程通过 {@link #runInsertBatch(Runnable)} / {@link #runUpdateBatch(Runnable)}
 * 在当前线程同步执行一个完整入站批次的处理，并累计该批次从开始到结束的墙钟时间（含出站
 * offer 与背压等待，不含轮询空闲和解码）。</p>
 */
public final class OrderSlotLaneExecutor implements AutoCloseable {

    private final ExecutorService insertExecutor;
    private final ExecutorService updateExecutor;
    private final LaneTiming insertTiming = new LaneTiming();
    private final LaneTiming updateTiming = new LaneTiming();
    private boolean started;
    private boolean closed;

    /** 一条执行线程累计执行批次任务的耗时快照（墙钟纳秒，不含队列空闲）。 */
    public record LaneTimingSnapshot(long executions, long totalNanos, long maxNanos) {

        public LaneTimingSnapshot {
            if (executions < 0L || totalNanos < 0L || maxNanos < 0L) {
                throw new IllegalArgumentException("lane timing values must be >= 0");
            }
        }

        public double totalMs() {
            return totalNanos / 1_000_000.0;
        }

        public double avgMs() {
            return executions == 0L ? 0.0 : totalNanos / 1_000_000.0 / executions;
        }

        public double maxMs() {
            return maxNanos / 1_000_000.0;
        }
    }

    /** @param slot Order Slot 编号，仅用于生成固定线程名 */
    public OrderSlotLaneExecutor(int slot) {
        if (slot < 0) {
            throw new IllegalArgumentException("slot must be >= 0: " + slot);
        }
        String prefix = "order-slot-" + slot + "-";
        this.insertExecutor = Executors.newSingleThreadExecutor(
                daemonThreadFactory(prefix + "insert"));
        this.updateExecutor = Executors.newSingleThreadExecutor(
                daemonThreadFactory(prefix + "update"));
    }

    /** 预先启动两条常驻线程（提交一个空任务），保证首次入站批次前线程已经就绪。 */
    public synchronized void start() {
        if (closed) {
            throw new IllegalStateException("order slot lane executor is closed");
        }
        if (started) {
            return;
        }
        started = true;
        Future<?> update = updateExecutor.submit(() -> { });
        Future<?> insert = insertExecutor.submit(() -> { });
        Throwable failure = awaitQuietly(update);
        Throwable insertFailure = awaitQuietly(insert);
        if (failure == null) {
            failure = insertFailure;
        } else if (insertFailure != null) {
            failure.addSuppressed(insertFailure);
        }
        if (failure != null) {
            throw new IllegalStateException("failed to start order slot lane threads", failure);
        }
    }

    /**
     * 在两条固定线程上分别启动独立轮询循环。每个循环只消费自己的入口队列，不等待另一条线。
     * 循环应自行捕获单批处理异常，保证只有关闭时才会退出。
     */
    public synchronized void start(Runnable insertLoop, Runnable updateLoop) {
        Objects.requireNonNull(insertLoop, "insertLoop");
        Objects.requireNonNull(updateLoop, "updateLoop");
        start();
        try {
            insertExecutor.submit(insertLoop);
            updateExecutor.submit(updateLoop);
        } catch (RejectedExecutionException e) {
            throw new IllegalStateException("order slot lane executor is closed", e);
        }
    }

    /** 在当前（insert 固定线程）线程同步执行一个批次并计时；异常在计时结束后原样抛出。 */
    public void runInsertBatch(Runnable task) {
        timed(task, insertTiming).run();
    }

    /** 在当前（update 固定线程）线程同步执行一个批次并计时；异常在计时结束后原样抛出。 */
    public void runUpdateBatch(Runnable task) {
        timed(task, updateTiming).run();
    }

    /** insert 线程自创建以来执行批次任务的累计耗时。 */
    public LaneTimingSnapshot insertTiming() {
        return insertTiming.snapshot();
    }

    /** update 线程自创建以来执行批次任务的累计耗时。 */
    public LaneTimingSnapshot updateTiming() {
        return updateTiming.snapshot();
    }

    /**
     * 只统计固定线程真正执行 batch 任务的时间（从任务开始到该线程完成本批次全部入站
     * 处理与出站发送/背压等待）；不包含轮询空闲、解码或等待另一条线的时间。
     */
    private static Runnable timed(Runnable task, LaneTiming timing) {
        return () -> {
            long startedNanos = System.nanoTime();
            try {
                task.run();
            } finally {
                timing.record(System.nanoTime() - startedNanos);
            }
        };
    }

    /** 等待已提交的启动任务结束。 */
    private static Throwable awaitQuietly(Future<?> future) {
        boolean interrupted = false;
        Throwable failure = null;
        while (true) {
            try {
                future.get();
                break;
            } catch (InterruptedException e) {
                interrupted = true;
            } catch (ExecutionException e) {
                failure = e.getCause();
                break;
            }
        }
        if (interrupted) {
            Thread.currentThread().interrupt();
        }
        return failure;
    }

    private static ThreadFactory daemonThreadFactory(String name) {
        return runnable -> {
            Thread thread = new Thread(runnable, name);
            thread.setDaemon(true);
            return thread;
        };
    }

    @Override
    public synchronized void close() {
        if (closed) {
            return;
        }
        closed = true;
        updateExecutor.shutdownNow();
        insertExecutor.shutdownNow();
        awaitTermination(updateExecutor);
        awaitTermination(insertExecutor);
    }

    private static void awaitTermination(ExecutorService executor) {
        boolean interrupted = false;
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(2L);
        while (true) {
            long remaining = deadline - System.nanoTime();
            if (remaining <= 0L) {
                break;
            }
            try {
                if (executor.awaitTermination(remaining, TimeUnit.NANOSECONDS)) {
                    break;
                }
            } catch (InterruptedException e) {
                interrupted = true;
            }
        }
        if (interrupted) {
            Thread.currentThread().interrupt();
        }
    }

    private static final class LaneTiming {

        private final LongAdder executions = new LongAdder();
        private final LongAdder totalNanos = new LongAdder();
        private final AtomicLong maxNanos = new AtomicLong();

        void record(long durationNanos) {
            executions.increment();
            totalNanos.add(durationNanos);
            long previous = maxNanos.get();
            while (durationNanos > previous
                    && !maxNanos.compareAndSet(previous, durationNanos)) {
                previous = maxNanos.get();
            }
        }

        LaneTimingSnapshot snapshot() {
            return new LaneTimingSnapshot(executions.sum(), totalNanos.sum(), maxNanos.get());
        }
    }
}
