package com.exchange.order.event;

import com.exchange.common.market.EventType;
import com.exchange.order.matching.engine.MatchingEngine;
import com.exchange.wal.metrics.QueueMetrics;
import com.exchange.wal.metrics.QueueMetricsRegistry;
import com.lmax.disruptor.BlockingWaitStrategy;
import com.lmax.disruptor.InsufficientCapacityException;
import com.lmax.disruptor.RingBuffer;
import com.lmax.disruptor.TimeoutException;
import com.lmax.disruptor.dsl.Disruptor;
import com.lmax.disruptor.dsl.ProducerType;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.LockSupport;

/**
 * Disruptor entry point for a symbol's matching engine: single producer publishes order
 * events, one consumer thread runs the matching logic.
 */
public final class MatchingEventLoop implements AutoCloseable, QueueMetrics {

    private static final AtomicInteger METRIC_SEQUENCE = new AtomicInteger();

    private final MatchingEngine engine;
    private final String metricName;
    private final Disruptor<OrderEvent> disruptor;
    private final RingBuffer<OrderEvent> ringBuffer;
    private final AtomicReference<Thread> consumerThread = new AtomicReference<>();
    private volatile long processedCount;
    private volatile long rejectedCount;
    private boolean started;

    public MatchingEventLoop(MatchingEngine engine, int capacity) {
        this(engine, capacity, "order-matching-" + METRIC_SEQUENCE.incrementAndGet());
    }

    public MatchingEventLoop(MatchingEngine engine, int capacity, String metricName) {
        if (engine == null) {
            throw new IllegalArgumentException("engine must not be null");
        }
        this.engine = engine;
        this.metricName = metricName;
        this.disruptor = new Disruptor<>(
                OrderEvent::new,
                capacity,
                runnable -> {
                    Thread thread = new Thread(runnable, "order-matching-event-loop");
                    thread.setDaemon(true);
                    consumerThread.set(thread);
                    return thread;
                },
                ProducerType.SINGLE,
                new BlockingWaitStrategy());
        this.disruptor.handleEventsWith(this::onEvent);
        this.ringBuffer = disruptor.getRingBuffer();
        QueueMetricsRegistry.register(this);
    }

    public void start() {
        if (started) {
            return;
        }
        started = true;
        disruptor.start();
    }

    /**
     * @return {@code false} when the ring buffer is full (caller must apply backpressure).
     */
    public boolean tryPublish(
            byte eventType,
            long orderId,
            long userId,
            long price,
            long quantity,
            int symbolId,
            byte side) {
        final long sequence;
        try {
            sequence = ringBuffer.tryNext();
        } catch (InsufficientCapacityException e) {
            return false;
        }
        OrderEvent event = ringBuffer.get(sequence);
        event.eventType = eventType;
        event.orderId = orderId;
        event.userId = userId;
        event.price = price;
        event.quantity = quantity;
        event.symbolId = symbolId;
        event.side = side;
        ringBuffer.publish(sequence);
        return true;
    }

    private void onEvent(OrderEvent event, long sequence, boolean endOfBatch) {
        switch (event.eventType) {
            case EventType.NEW_ORDER ->
                    engine.submitLimit(event.orderId, event.userId, event.price, event.quantity, event.side);
            case EventType.CANCEL_ORDER -> engine.cancel(event.orderId);
            case EventType.MODIFY_ORDER -> engine.modify(event.orderId, event.price, event.quantity);
            default -> rejectedCount++;
        }
        processedCount++;
    }

    public long processedCount() {
        return processedCount;
    }

    public long rejectedCount() {
        return rejectedCount;
    }

    public int capacity() {
        return ringBuffer.getBufferSize();
    }

    @Override
    public String name() {
        return metricName;
    }

    @Override
    public long size() {
        long cursor = ringBuffer.getCursor();
        long minimum = ringBuffer.getMinimumGatingSequence();
        return minimum < 0L ? cursor + 1L : Math.max(0L, cursor - minimum);
    }

    public boolean awaitProcessed(long target, long timeoutMillis) {
        long deadline = System.nanoTime() + timeoutMillis * 1_000_000L;
        while (processedCount < target) {
            if (System.nanoTime() > deadline) {
                return false;
            }
            LockSupport.parkNanos(200L);
        }
        return true;
    }

    @Override
    public void close() {
        QueueMetricsRegistry.unregister(metricName);
        disruptor.halt();
        Thread thread = consumerThread.get();
        if (started && thread != null) {
            try {
                thread.join(2_000L);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
        try {
            disruptor.shutdown(2L, TimeUnit.SECONDS);
        } catch (TimeoutException e) {
            // best effort on shutdown
        }
    }
}
