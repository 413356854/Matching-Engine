package com.exchange.transport.aeron;

import io.aeron.Aeron;
import io.aeron.Publication;
import io.aeron.Subscription;
import io.aeron.logbuffer.FragmentHandler;
import java.nio.ByteBuffer;
import java.nio.file.Path;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.LockSupport;
import org.agrona.DirectBuffer;
import org.agrona.concurrent.IdleStrategy;
import org.agrona.concurrent.UnsafeBuffer;

/**
 * Minimal Aeron IPC transport: one publication + one subscription per stream.
 * Test/launcher oriented; production wiring uses separate publishers/subscribers per direction.
 */
public final class AeronTransport implements AutoCloseable {

    public interface MessageHandler {
        void onMessage(byte[] payload);
    }

    private final Aeron aeron;
    private final Publication publication;
    private final Subscription subscription;
    private final AtomicLong offered = new AtomicLong();
    private final AtomicLong received = new AtomicLong();
    private final AtomicLong backpressure = new AtomicLong();
    private volatile boolean running;
    private Thread pollThread;

    private AeronTransport(Aeron aeron, Publication publication, Subscription subscription) {
        this.aeron = aeron;
        this.publication = publication;
        this.subscription = subscription;
    }

    public static AeronTransport open(Path aeronDir, String channel, int streamId) {
        Aeron aeron = AeronSupport.connect(aeronDir);
        Publication publication = aeron.addPublication(channel, streamId);
        Subscription subscription = aeron.addSubscription(channel, streamId);
        return new AeronTransport(aeron, publication, subscription);
    }

    public void start(MessageHandler handler) {
        if (running) {
            return;
        }
        running = true;
        pollThread = new Thread(() -> pollLoop(handler), "aeron-transport-" + publication.streamId());
        pollThread.setDaemon(true);
        pollThread.start();
    }

    private void pollLoop(MessageHandler handler) {
        IdleStrategy idle = AeronIdleStrategies.create();
        FragmentHandler fragmentHandler = (buffer, offset, length, header) -> {
            byte[] copy = new byte[length];
            buffer.getBytes(offset, copy);
            received.incrementAndGet();
            handler.onMessage(copy);
        };
        while (running) {
            int fragments = subscription.poll(fragmentHandler, 10);
            idle.idle(fragments);
        }
    }

    /** @return false when Aeron applies backpressure (caller must retry/back off). */
    public boolean send(byte[] payload) {
        if (payload == null || payload.length == 0) {
            throw new IllegalArgumentException("payload must not be empty");
        }
        UnsafeBuffer buffer = new UnsafeBuffer(ByteBuffer.allocateDirect(payload.length));
        buffer.putBytes(0, payload);
        long result = publication.offer((DirectBuffer) buffer, 0, payload.length);
        if (result < 0L) {
            backpressure.incrementAndGet();
            return false;
        }
        offered.incrementAndGet();
        return true;
    }

    public boolean awaitReceived(long target, long timeoutMillis) {
        long deadline = System.nanoTime() + timeoutMillis * 1_000_000L;
        while (received.get() < target) {
            if (System.nanoTime() > deadline) {
                return false;
            }
            LockSupport.parkNanos(200L);
        }
        return true;
    }

    public long offeredCount() {
        return offered.get();
    }

    public long receivedCount() {
        return received.get();
    }

    public long backpressureCount() {
        return backpressure.get();
    }

    public int streamId() {
        return publication.streamId();
    }

    @Override
    public void close() {
        running = false;
        if (pollThread != null) {
            try {
                pollThread.join(2_000L);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
        subscription.close();
        publication.close();
        aeron.close();
    }
}
