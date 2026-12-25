package com.exchange.transport.aeron;

import com.exchange.common.api.OrderQueryRequest;
import com.exchange.common.api.OrderQueryResult;
import com.exchange.common.rpc.OrderQueryCodec;
import io.aeron.Aeron;
import io.aeron.FragmentAssembler;
import io.aeron.Publication;
import io.aeron.Subscription;
import io.aeron.logbuffer.FragmentHandler;
import java.lang.System.Logger;
import java.lang.System.Logger.Level;
import java.nio.file.Path;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.LockSupport;
import org.agrona.concurrent.IdleStrategy;
import org.agrona.concurrent.UnsafeBuffer;

/**
 * Order 当前委托查询的 Aeron 客户端（Gateway / Admin 共用）。
 *
 * <p>发布查询请求到 Order 查询流，并在应答流上按 correlationId 匹配响应；每次查询有超时，
 * Order 服务不可用时抛出 {@link IllegalStateException}，调用方决定降级/503。</p>
 */
public final class OrderQueryClient implements AutoCloseable {

    private static final Logger LOG = System.getLogger(OrderQueryClient.class.getName());

    private final Aeron aeron;
    private final boolean ownsAeron;
    private final Publication publication;
    private final Subscription subscription;
    private final Map<Long, CompletableFuture<OrderQueryCodec.Response>> pending =
            new ConcurrentHashMap<>();
    private final AtomicLong correlation =
            new AtomicLong(ThreadLocalRandom.current().nextLong(1L << 32, 1L << 62));
    private final long timeoutMillis;
    private final Thread dispatcher;
    private volatile boolean running = true;

    private OrderQueryClient(
            Aeron aeron,
            boolean ownsAeron,
            Publication publication,
            Subscription subscription,
            long timeoutMillis) {
        this.aeron = aeron;
        this.ownsAeron = ownsAeron;
        this.publication = publication;
        this.subscription = subscription;
        this.timeoutMillis = Math.max(1L, timeoutMillis);
        this.dispatcher = new Thread(this::pollLoop, "order-query-replies");
        this.dispatcher.setDaemon(true);
    }

    /** 使用已有 Aeron 连接打开查询客户端（不自建、不关闭 Aeron）。 */
    public static OrderQueryClient open(
            Aeron aeron,
            String channel,
            int queryStream,
            int replyStream,
            long timeoutMillis) {
        return open(aeron, channel, queryStream, replyStream, timeoutMillis, false);
    }

    /** 自建 Aeron 连接的便捷版本（Admin 等独立进程使用）。 */
    public static OrderQueryClient open(
            Path aeronDir,
            String channel,
            int queryStream,
            int replyStream,
            long timeoutMillis) {
        Aeron aeron = AeronSupport.connect(aeronDir);
        try {
            return open(aeron, channel, queryStream, replyStream, timeoutMillis, true);
        } catch (RuntimeException e) {
            aeron.close();
            throw e;
        }
    }

    private static OrderQueryClient open(
            Aeron aeron,
            String channel,
            int queryStream,
            int replyStream,
            long timeoutMillis,
            boolean ownsAeron) {
        if (aeron == null) {
            throw new IllegalArgumentException("aeron must not be null");
        }
        Publication publication = null;
        Subscription subscription = null;
        try {
            publication = aeron.addPublication(channel, queryStream);
            subscription = aeron.addSubscription(channel, replyStream);
        } catch (RuntimeException e) {
            if (publication != null) {
                publication.close();
            }
            if (subscription != null) {
                subscription.close();
            }
            throw e;
        }
        OrderQueryClient client =
                new OrderQueryClient(aeron, ownsAeron, publication, subscription, timeoutMillis);
        client.dispatcher.start();
        return client;
    }

    /** 前端用户查询当前委托（Order 侧只从 ordersByUser 过滤）。 */
    public OrderQueryResult queryUser(OrderQueryRequest request) {
        return query(request, OrderQueryCodec.Scope.USER);
    }

    /** 后台查询当前委托（Order 侧按交易对 ordersBySymbol 过滤，带 userId 时取小集）。 */
    public OrderQueryResult queryAdmin(OrderQueryRequest request) {
        return query(request, OrderQueryCodec.Scope.ADMIN);
    }

    private OrderQueryResult query(OrderQueryRequest request, OrderQueryCodec.Scope scope) {
        if (!running) {
            throw new IllegalStateException("order query client is closed");
        }
        long correlationId = correlation.incrementAndGet();
        CompletableFuture<OrderQueryCodec.Response> future = new CompletableFuture<>();
        pending.put(correlationId, future);
        try {
            byte[] payload = OrderQueryCodec.encodeRequest(correlationId, scope, request);
            if (!offer(payload)) {
                pending.remove(correlationId);
                throw new IllegalStateException("order query request send failed");
            }
            OrderQueryCodec.Response response = future.get(timeoutMillis, TimeUnit.MILLISECONDS);
            return response.result();
        } catch (TimeoutException e) {
            pending.remove(correlationId);
            throw new IllegalStateException(
                    "order query timeout after " + timeoutMillis + "ms", e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            pending.remove(correlationId);
            throw new IllegalStateException("order query interrupted", e);
        } catch (ExecutionException e) {
            pending.remove(correlationId);
            throw new IllegalStateException("order query failed", e.getCause());
        }
    }

    private boolean offer(byte[] payload) {
        UnsafeBuffer buffer = new UnsafeBuffer(payload);
        long deadline = System.nanoTime() + timeoutMillis * 1_000_000L;
        while (running) {
            long result = publication.offer(buffer, 0, payload.length);
            if (result >= 0L) {
                return true;
            }
            if (result == Publication.CLOSED) {
                return false;
            }
            if (System.nanoTime() > deadline) {
                return false;
            }
            LockSupport.parkNanos(200L);
        }
        return false;
    }

    private void pollLoop() {
        IdleStrategy idle = AeronIdleStrategies.create();
        FragmentHandler handler = (buffer, offset, length, header) -> {
            if (length <= 0 || !running) {
                return;
            }
            byte[] payload = new byte[length];
            buffer.getBytes(offset, payload);
            try {
                OrderQueryCodec.Response response = OrderQueryCodec.decodeResponse(payload);
                CompletableFuture<OrderQueryCodec.Response> future =
                        pending.remove(response.correlationId());
                if (future != null) {
                    future.complete(response);
                }
            } catch (RuntimeException e) {
                LOG.log(Level.WARNING, "failed to decode order query response", e);
            }
        };
        FragmentAssembler assembler = new FragmentAssembler(handler);
        while (running) {
            int fragments = subscription.poll(assembler, 64);
            idle.idle(fragments);
        }
    }

    @Override
    public void close() {
        running = false;
        try {
            dispatcher.join(2_000L);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        for (CompletableFuture<OrderQueryCodec.Response> future : pending.values()) {
            future.completeExceptionally(new IllegalStateException("order query client closed"));
        }
        pending.clear();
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
        if (ownsAeron) {
            aeron.close();
        }
    }
}
