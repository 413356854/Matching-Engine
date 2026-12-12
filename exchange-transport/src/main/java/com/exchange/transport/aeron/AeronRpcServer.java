package com.exchange.transport.aeron;

import io.aeron.Aeron;
import io.aeron.Publication;
import io.aeron.Subscription;
import java.nio.ByteBuffer;
import java.nio.file.Path;
import org.agrona.concurrent.SleepingIdleStrategy;
import org.agrona.concurrent.UnsafeBuffer;

/**
 * Simple Aeron request/response server: request stream in, response stream out.
 * Wire message = correlationId(long) + request payload; response = correlationId + response payload.
 */
public final class AeronRpcServer implements AutoCloseable {

    public interface Handler {
        byte[] handle(byte[] request);
    }

    private final Aeron aeron;
    private final Subscription subscription;
    private final Publication publication;
    private final String name;
    private final Handler handler;
    private final Thread pollThread;
    private volatile boolean running = true;

    private AeronRpcServer(
            Aeron aeron, Subscription subscription, Publication publication, String name, Handler handler) {
        this.aeron = aeron;
        this.subscription = subscription;
        this.publication = publication;
        this.name = name;
        this.handler = handler;
        this.pollThread = new Thread(this::pollLoop, "aeron-rpc-server-" + name);
        this.pollThread.setDaemon(true);
        this.pollThread.start();
    }

    public static AeronRpcServer start(
            Path aeronDir,
            String channel,
            int requestStreamId,
            int responseStreamId,
            String name,
            Handler handler) {
        Aeron aeron = AeronSupport.connect(aeronDir);
        Subscription subscription = aeron.addSubscription(channel, requestStreamId);
        Publication publication = aeron.addPublication(channel, responseStreamId);
        return new AeronRpcServer(aeron, subscription, publication, name, handler);
    }

    private void pollLoop() {
        SleepingIdleStrategy idle = new SleepingIdleStrategy(100);
        while (running) {
            int fragments = subscription.poll((buffer, offset, length, header) -> {
                if (length < Long.BYTES) {
                    return;
                }
                long correlationId = buffer.getLong(offset);
                byte[] request = new byte[length - Long.BYTES];
                buffer.getBytes(offset + Long.BYTES, request);
                byte[] response;
                try {
                    response = handler.handle(request);
                } catch (RuntimeException e) {
                    System.getLogger(AeronRpcServer.class.getName()).log(
                            System.Logger.Level.ERROR, "aeron rpc handler failed: " + name, e);
                    return;
                }
                respond(correlationId, response);
            }, 10);
            idle.idle(fragments);
        }
    }

    private void respond(long correlationId, byte[] response) {
        byte[] payload = response == null ? new byte[0] : response;
        UnsafeBuffer buffer = new UnsafeBuffer(ByteBuffer.allocateDirect(Long.BYTES + payload.length));
        buffer.putLong(0, correlationId);
        buffer.putBytes(Long.BYTES, payload);
        long deadline = System.nanoTime() + 5_000_000_000L;
        while (running) {
            long result = publication.offer(buffer, 0, Long.BYTES + payload.length);
            if (result >= 0L) {
                return;
            }
            if (System.nanoTime() > deadline) {
                System.getLogger(AeronRpcServer.class.getName()).log(
                        System.Logger.Level.WARNING, "aeron rpc response timeout: " + name);
                return;
            }
            Thread.onSpinWait();
        }
    }

    public int requestStreamId() {
        return subscription.streamId();
    }

    public int responseStreamId() {
        return publication.streamId();
    }

    @Override
    public void close() {
        running = false;
        try {
            pollThread.join(2_000L);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        subscription.close();
        publication.close();
        aeron.close();
    }
}