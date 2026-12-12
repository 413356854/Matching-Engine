package com.exchange.transport.aeron;

import io.aeron.Aeron;
import io.aeron.Publication;
import io.aeron.Subscription;
import java.nio.ByteBuffer;
import java.nio.file.Path;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicLong;
import org.agrona.concurrent.SleepingIdleStrategy;
import org.agrona.concurrent.UnsafeBuffer;

/** Simple Aeron request/response client with correlation-id dispatch. */
public final class AeronRpcClient implements AutoCloseable {

    private final Aeron aeron;
    private final Publication publication;
    private final Subscription subscription;
    private final Map<Long, CompletableFuture<byte[]>> pending = new ConcurrentHashMap<>();
    private final AtomicLong correlation = new AtomicLong();
    private final Thread pollThread;
    private volatile boolean running = true;

    private AeronRpcClient(Aeron aeron, Publication publication, Subscription subscription) {
        this.aeron = aeron;
        this.publication = publication;
        this.subscription = subscription;
        this.pollThread = new Thread(this::pollLoop, "aeron-rpc-client");
        this.pollThread.setDaemon(true);
        this.pollThread.start();
    }

    public static AeronRpcClient open(
            Path aeronDir, String channel, int requestStreamId, int responseStreamId) {
        Aeron aeron = AeronSupport.connect(aeronDir);
        Publication publication = aeron.addPublication(channel, requestStreamId);
        Subscription subscription = aeron.addSubscription(channel, responseStreamId);
        return new AeronRpcClient(aeron, publication, subscription);
    }

    private void pollLoop() {
        SleepingIdleStrategy idle = new SleepingIdleStrategy(100);
        while (running) {
            int fragments = subscription.poll((buffer, offset, length, header) -> {
                if (length < Long.BYTES) {
                    return;
                }
                long correlationId = buffer.getLong(offset);
                byte[] response = new byte[length - Long.BYTES];
                buffer.getBytes(offset + Long.BYTES, response);
                CompletableFuture<byte[]> future = pending.remove(correlationId);
                if (future != null) {
                    future.complete(response);
                }
            }, 10);
            idle.idle(fragments);
        }
    }

    public byte[] request(byte[] payload, long timeoutMillis) {
        long correlationId = correlation.incrementAndGet();
        CompletableFuture<byte[]> future = new CompletableFuture<>();
        pending.put(correlationId, future);
        try {
            send(correlationId, payload, timeoutMillis);
            return future.get(timeoutMillis, TimeUnit.MILLISECONDS);
        } catch (TimeoutException e) {
            throw new IllegalStateException("aeron rpc timeout after " + timeoutMillis + "ms", e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("aeron rpc interrupted", e);
        } catch (ExecutionException e) {
            throw new IllegalStateException("aeron rpc failed", e.getCause());
        } finally {
            pending.remove(correlationId);
        }
    }

    private void send(long correlationId, byte[] payload, long timeoutMillis) {
        byte[] data = payload == null ? new byte[0] : payload;
        UnsafeBuffer buffer = new UnsafeBuffer(ByteBuffer.allocateDirect(Long.BYTES + data.length));
        buffer.putLong(0, correlationId);
        buffer.putBytes(Long.BYTES, data);
        long deadline = System.nanoTime() + timeoutMillis * 1_000_000L;
        while (running) {
            long result = publication.offer(buffer, 0, Long.BYTES + data.length);
            if (result >= 0L) {
                return;
            }
            if (System.nanoTime() > deadline) {
                throw new IllegalStateException("aeron rpc send timeout (backpressure)");
            }
            Thread.onSpinWait();
        }
        throw new IllegalStateException("aeron rpc client closed");
    }

    @Override
    public void close() {
        running = false;
        try {
            pollThread.join(2_000L);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        pending.values().forEach(future -> future.completeExceptionally(
                new IllegalStateException("aeron rpc client closed")));
        pending.clear();
        subscription.close();
        publication.close();
        aeron.close();
    }
}