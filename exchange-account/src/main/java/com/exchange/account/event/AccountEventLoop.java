package com.exchange.account.event;

import com.exchange.account.AccountResult;
import com.exchange.account.partition.AccountEngine;
import com.lmax.disruptor.BlockingWaitStrategy;
import com.lmax.disruptor.InsufficientCapacityException;
import com.lmax.disruptor.RingBuffer;
import com.lmax.disruptor.TimeoutException;
import com.lmax.disruptor.dsl.Disruptor;
import com.lmax.disruptor.dsl.ProducerType;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Per-slot account Disruptor: multi-producer publishes, one consumer thread serializes all
 * account operations for accounts assigned to this slot index.
 */
public final class AccountEventLoop implements AutoCloseable {

    private final AccountEngine engine;
    private final int slotIndex;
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
    }

    public void start() {
        if (!started) {
            started = true;
            disruptor.start();
        }
    }

    public boolean tryPublishFreeze(
            long accountId, long orderId, long freezeId, int assetId, long amount) {
        return tryPublish(AccountEvent.FREEZE, accountId, orderId, freezeId, 0L, (byte) 0, assetId, amount);
    }

    public boolean tryPublishRelease(long accountId, long orderId) {
        return tryPublish(AccountEvent.RELEASE, accountId, orderId, 0L, 0L, (byte) 0, 0, 0L);
    }

    public boolean tryPublishSettleLeg(
            long accountId, long tradeId, byte legType, long orderId, int assetId, long amount) {
        return tryPublish(
                AccountEvent.SETTLE_LEG, accountId, orderId, 0L, tradeId, legType, assetId, amount);
    }

    private boolean tryPublish(
            byte eventType,
            long accountId,
            long orderId,
            long freezeId,
            long tradeId,
            byte legType,
            int assetId,
            long amount) {
        if (engine.slotIndex(accountId) != slotIndex) {
            throw new IllegalArgumentException(
                    "account " + accountId + " does not belong to slot " + slotIndex);
        }
        final long sequence;
        try {
            sequence = ringBuffer.tryNext();
        } catch (InsufficientCapacityException e) {
            return false;
        }
        AccountEvent event = ringBuffer.get(sequence);
        event.eventType = eventType;
        event.accountId = accountId;
        event.orderId = orderId;
        event.freezeId = freezeId;
        event.tradeId = tradeId;
        event.legType = legType;
        event.assetId = assetId;
        event.amount = amount;
        ringBuffer.publish(sequence);
        return true;
    }

    private void onEvent(AccountEvent event, long sequence, boolean endOfBatch) {
        switch (event.eventType) {
            case AccountEvent.FREEZE ->
                    engine.account(event.accountId)
                            .freeze(event.orderId, event.freezeId, event.assetId, event.amount);
            case AccountEvent.RELEASE -> engine.account(event.accountId).releaseOrder(event.orderId);
            case AccountEvent.SETTLE_LEG ->
                    engine.account(event.accountId)
                            .settleLeg(event.tradeId, event.legType, event.orderId, event.assetId, event.amount);
            default -> rejectedCount.incrementAndGet();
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

    public boolean awaitProcessed(long target, long timeoutMillis) {
        long deadline = System.nanoTime() + timeoutMillis * 1_000_000L;
        while (processedCount.get() < target) {
            if (System.nanoTime() > deadline) {
                return false;
            }
            Thread.onSpinWait();
        }
        return true;
    }

    @Override
    public void close() {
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