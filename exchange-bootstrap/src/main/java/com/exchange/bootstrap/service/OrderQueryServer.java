package com.exchange.bootstrap.service;

import com.exchange.common.api.OrderQueryRequest;
import com.exchange.common.api.OrderQueryResult;
import com.exchange.common.rpc.OrderQueryCodec;
import com.exchange.transport.aeron.AeronIdleStrategies;
import io.aeron.Aeron;
import io.aeron.FragmentAssembler;
import io.aeron.Publication;
import io.aeron.Subscription;
import io.aeron.logbuffer.FragmentHandler;
import java.lang.System.Logger;
import java.lang.System.Logger.Level;
import java.util.concurrent.locks.LockSupport;
import org.agrona.concurrent.IdleStrategy;
import org.agrona.concurrent.UnsafeBuffer;

/**
 * Order 当前委托只读查询服务。
 *
 * <p>独立于 WAL 与 insert/update 撮合 lane：单独线程轮询查询流，读取各 Order Slot 的
 * userId/symbolId 实时索引并通过应答流返回；查询不产生历史、不写 WAL、不影响撮合顺序。</p>
 */
public final class OrderQueryServer implements AutoCloseable {

    private static final Logger LOG = System.getLogger(OrderQueryServer.class.getName());
    private static final long REPLY_OFFER_TIMEOUT_NANOS = 1_000_000_000L;

    private final Subscription subscription;
    private final Publication publication;
    private final AeronOrderServer orderServer;
    private final Thread worker;
    private UnsafeBuffer sendBuffer = new UnsafeBuffer(new byte[2_048]);
    private volatile boolean running = true;

    private OrderQueryServer(
            Subscription subscription,
            Publication publication,
            AeronOrderServer orderServer) {
        this.subscription = subscription;
        this.publication = publication;
        this.orderServer = orderServer;
        this.worker = new Thread(this::run, "order-query");
        this.worker.setDaemon(true);
    }

    public static OrderQueryServer start(
            Aeron aeron,
            String channel,
            int queryStream,
            int replyStream,
            AeronOrderServer orderServer) {
        if (aeron == null) {
            throw new IllegalArgumentException("aeron must not be null");
        }
        if (orderServer == null) {
            throw new IllegalArgumentException("orderServer must not be null");
        }
        Subscription subscription = aeron.addSubscription(channel, queryStream);
        Publication publication = null;
        try {
            publication = aeron.addPublication(channel, replyStream);
            OrderQueryServer server =
                    new OrderQueryServer(subscription, publication, orderServer);
            server.worker.start();
            return server;
        } catch (RuntimeException e) {
            if (publication != null) {
                publication.close();
            }
            subscription.close();
            throw e;
        }
    }

    private void run() {
        IdleStrategy idle = AeronIdleStrategies.create();
        FragmentHandler handler = (buffer, offset, length, header) -> {
            if (length <= 0 || !running) {
                return;
            }
            byte[] payload = new byte[length];
            buffer.getBytes(offset, payload);
            try {
                handle(payload);
            } catch (RuntimeException e) {
                LOG.log(Level.WARNING, "failed to handle order query", e);
            }
        };
        FragmentAssembler assembler = new FragmentAssembler(handler);
        while (running) {
            int fragments = subscription.poll(assembler, 64);
            idle.idle(fragments);
        }
    }

    private void handle(byte[] payload) {
        OrderQueryCodec.Request request = OrderQueryCodec.decodeRequest(payload);
        OrderQueryRequest query = request.query();
        OrderQueryResult result = switch (request.scope()) {
            case USER -> orderServer.queryUserOrders(
                    query.userId(), query.symbolId(), query.statusMask(),
                    query.offset(), query.limit());
            case ADMIN -> orderServer.queryAdminOrders(
                    query.symbolId(), query.userId(), query.statusMask(),
                    query.offset(), query.limit());
        };
        byte[] response = OrderQueryCodec.encodeResponse(request.correlationId(), result);
        if (!offer(response)) {
            LOG.log(Level.WARNING, "failed to offer order query response: correlationId={0}",
                    Long.toString(request.correlationId()));
        }
    }

    private boolean offer(byte[] payload) {
        if (payload.length > sendBuffer.capacity()) {
            sendBuffer = new UnsafeBuffer(new byte[payload.length]);
        }
        sendBuffer.putBytes(0, payload, 0, payload.length);
        long deadline = System.nanoTime() + REPLY_OFFER_TIMEOUT_NANOS;
        while (running) {
            long result = publication.offer(sendBuffer, 0, payload.length);
            if (result >= 0L) {
                return true;
            }
            if (result == Publication.CLOSED) {
                return false;
            }
            if (System.nanoTime() > deadline) {
                return false;
            }
            LockSupport.parkNanos(100_000L);
        }
        return false;
    }

    @Override
    public void close() {
        running = false;
        try {
            worker.join(2_000L);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        try {
            subscription.close();
        } catch (RuntimeException ignored) {
            // best effort
        }
        try {
            publication.close();
        } catch (RuntimeException ignored) {
            // best effort
        }
    }
}
