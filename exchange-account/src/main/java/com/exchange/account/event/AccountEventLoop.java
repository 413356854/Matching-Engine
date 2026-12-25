package com.exchange.account.event;

import com.exchange.account.partition.AccountEngine;
import com.exchange.wal.metrics.QueueMetrics;
import com.exchange.wal.metrics.QueueMetricsRegistry;
import com.lmax.disruptor.BlockingWaitStrategy;
import com.lmax.disruptor.InsufficientCapacityException;
import com.lmax.disruptor.RingBuffer;
import com.lmax.disruptor.TimeoutException;
import com.lmax.disruptor.dsl.Disruptor;
import com.lmax.disruptor.dsl.ProducerType;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.LockSupport;

/**
 * Per-slot account Disruptor: multi-producer publishes, one consumer thread serializes all
 * account operations for accounts assigned to this slot index.
 */
public final class AccountEventLoop implements AutoCloseable, QueueMetrics {

    private final AccountEngine engine;
    private final int slotIndex;
    private final String metricName;
    private final Disruptor<AccountEvent> disruptor;
    private final RingBuffer<AccountEvent> ringBuffer;
    private final AtomicReference<Thread> consumerThread = new AtomicReference<>();
    private final java.util.concurrent.atomic.AtomicLong processedCount =
            new java.util.concurrent.atomic.AtomicLong();
    private final java.util.concurrent.atomic.AtomicLong rejectedCount =
            new java.util.concurrent.atomic.AtomicLong();
    private volatile boolean started;

    public AccountEventLoop(AccountEngine engine, int slotIndex, int capacity) {
        if (engine == null) {
            throw new IllegalArgumentException("engine must not be null");
        }
        if (slotIndex < 0 || slotIndex >= engine.slotCount()) {
            throw new IllegalArgumentException("invalid slotIndex: " + slotIndex);
        }
        this.engine = engine;
        this.slotIndex = slotIndex;
        this.metricName = "account-slot-" + slotIndex;
        this.disruptor = new Disruptor<>(
                AccountEvent::new,
                capacity,
                runnable -> {
                    Thread thread = new Thread(runnable, "account-slot-" + slotIndex);
                    thread.setDaemon(true);
                    consumerThread.set(thread);
                    return thread;
                },
                ProducerType.MULTI,
                new BlockingWaitStrategy());
        this.disruptor.handleEventsWith(this::onEvent);
        this.ringBuffer = disruptor.getRingBuffer();
        QueueMetricsRegistry.register(this);
    }

    public void start() {
        if (!started) {
            started = true;
            disruptor.start();
        }
    }

    public boolean tryPublishFreeze(long userId, long orderId, int accountId, long amount) {
        return tryPublish(AccountEvent.FREEZE, userId, orderId, 0L, accountId, amount, 0, 0L);
    }

    public boolean tryPublishRelease(long userId, long orderId, int accountId, long amount) {
        return tryPublish(AccountEvent.RELEASE, userId, orderId, 0L, accountId, amount, 0, 0L);
    }

    public boolean tryPublishSettle(
            long userId,
            long tradeId,
            long orderId,
            int debitAccountId,
            long debitAmount,
            int creditAccountId,
            long creditAmount) {
        return tryPublish(AccountEvent.SETTLE, userId, orderId, tradeId,
                debitAccountId, debitAmount, creditAccountId, creditAmount);
    }

    private boolean tryPublish(
            byte eventType,
            long userId,
            long orderId,
            long tradeId,
            int accountId,
            long amount,
            int creditAccountId,
            long creditAmount) {
        if (engine.slotIndex(userId) != slotIndex) {
            throw new IllegalArgumentException(
                    "account " + userId + " does not belong to slot " + slotIndex);
        }
        final long sequence;
        try {
            sequence = ringBuffer.tryNext();
        } catch (InsufficientCapacityException e) {
            return false;
        }
        AccountEvent event = ringBuffer.get(sequence);
        event.eventType = eventType;
        event.userId = userId;
        event.orderId = orderId;
        event.tradeId = tradeId;
        event.accountId = accountId;
        event.amount = amount;
        event.creditAccountId = creditAccountId;
        event.creditAmount = creditAmount;
        ringBuffer.publish(sequence);
        return true;
    }

    private void onEvent(AccountEvent event, long sequence, boolean endOfBatch) {
        switch (event.eventType) {
            case AccountEvent.FREEZE ->
                    engine.freeze(event.userId, event.orderId, event.accountId, event.amount);
            case AccountEvent.RELEASE ->
                    engine.release(event.userId, event.orderId, event.accountId, event.amount);
            case AccountEvent.SETTLE ->
                    engine.settle(event.userId, event.tradeId, event.orderId,
                            event.accountId, event.amount, event.creditAccountId, event.creditAmount);
            default -> rejectedCount.incrementAndGet();
        }
        if (endOfBatch) {
            engine.flushFundsFlow();
        }
        processedCount.incrementAndGet();
    }

    public long processedCount() {
        return processedCount.get();
    }

    public long rejectedCount() {
        return rejectedCount.get();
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
        while (processedCount.get() < target) {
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
            // best effort
        }
    }
}
