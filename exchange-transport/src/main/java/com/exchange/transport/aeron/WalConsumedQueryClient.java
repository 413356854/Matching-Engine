package com.exchange.transport.aeron;

import com.exchange.common.api.WalConsumedModel;
import com.exchange.common.api.WalConsumedQueryRequest;
import com.exchange.common.api.WalConsumedQueryResult;
import com.exchange.common.rpc.WalConsumedQueryCodec;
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
 * WAL 重启控制的 Aeron 客户端（沿用原 consumed 查询协议与兼容类名）。
 *
 * <p>向 WAL 的独立控制流发送 {@code model+slot}，在应答流按 correlationId 匹配结果。
 * 连接申请 Stream 对（默认 1510/1511）调用会关闭 WAL 上游消费并返回稳定 consumed
 * 快照；连接完成 Stream 对（默认 1512/1513）调用会提交重启完成通知。控制会改变 WAL
 * 消费状态，不再是只读查询；同一 {@code model+slot} 重试申请/完成均幂等。客户端可跨
 * 进程使用，超时只表示结果未知，不应回退为读取 WAL 文件。客户端线程只负责应答收发，
 * 不参与 Order/Account 的消费或撮合线程。</p>
 */
public final class WalConsumedQueryClient implements AutoCloseable {

    private static final Logger LOG =
            System.getLogger(WalConsumedQueryClient.class.getName());

    private final Aeron aeron;
    private final boolean ownsAeron;
    private final Publication publication;
    private final Subscription subscription;
    private final Map<Long, CompletableFuture<WalConsumedQueryCodec.Response>> pending =
            new ConcurrentHashMap<>();
    private final AtomicLong correlation =
            new AtomicLong(ThreadLocalRandom.current().nextLong(1L << 32, 1L << 62));
    private final long timeoutMillis;
    private final Thread dispatcher;
    private volatile boolean running = true;

    private WalConsumedQueryClient(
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
        this.dispatcher = new Thread(this::pollLoop, "wal-consumed-query-replies");
        this.dispatcher.setDaemon(true);
    }

    /** 使用已有 Aeron 连接打开查询客户端（不自建、不关闭 Aeron）。 */
    public static WalConsumedQueryClient open(
            Aeron aeron,
            String channel,
            int queryStream,
            int replyStream,
            long timeoutMillis) {
        return open(aeron, channel, queryStream, replyStream, timeoutMillis, false);
    }

    /** 自建 Aeron 连接的便捷版本（WAL 独立进程之外的调用方使用）。 */
    public static WalConsumedQueryClient open(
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

    private static WalConsumedQueryClient open(
            Aeron aeron,
            String channel,
            int queryStream,
            int replyStream,
            long timeoutMillis,
            boolean ownsAeron) {
        if (aeron == null) {
            throw new IllegalArgumentException("aeron must not be null");
        }
        if (channel == null || channel.isBlank()) {
            throw new IllegalArgumentException("channel must not be blank");
        }
        if (queryStream <= 0 || replyStream <= 0 || queryStream == replyStream) {
            throw new IllegalArgumentException(
                    "query/reply stream ids must be > 0 and different");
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
        WalConsumedQueryClient client = new WalConsumedQueryClient(
                aeron, ownsAeron, publication, subscription, timeoutMillis);
        client.dispatcher.start();
        return client;
    }

    /** 向所连接的控制服务发送 Order Slot 请求（申请返回稳定快照，完成返回完成时快照）。 */
    public WalConsumedQueryResult queryOrderSlot(int slot) {
        return query(WalConsumedModel.ORDER_SLOT, slot);
    }

    /** 向所连接的控制服务发送 Account Slot 请求（操作类型由服务端 Stream 对决定）。 */
    public WalConsumedQueryResult queryAccountSlot(int slot) {
        return query(WalConsumedModel.ACCOUNT_SLOT, slot);
    }

    /** 按 model+slot 发送一次重启申请或完成控制请求。 */
    public WalConsumedQueryResult query(WalConsumedModel model, int slot) {
        return query(new WalConsumedQueryRequest(model, slot));
    }

    public WalConsumedQueryResult query(WalConsumedQueryRequest request) {
        if (request == null) {
            throw new IllegalArgumentException("request must not be null");
        }
        if (!running) {
            throw new IllegalStateException("WAL consumed query client is closed");
        }
        long correlationId = correlation.incrementAndGet();
        CompletableFuture<WalConsumedQueryCodec.Response> future = new CompletableFuture<>();
        pending.put(correlationId, future);
        try {
            byte[] payload = WalConsumedQueryCodec.encodeRequest(correlationId, request);
            if (!offer(payload)) {
                pending.remove(correlationId);
                throw new IllegalStateException("WAL consumed query request send failed");
            }
            WalConsumedQueryCodec.Response response =
                    future.get(timeoutMillis, TimeUnit.MILLISECONDS);
            return response.result();
        } catch (TimeoutException e) {
            pending.remove(correlationId);
            throw new IllegalStateException(
                    "WAL consumed query timeout after " + timeoutMillis + "ms", e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            pending.remove(correlationId);
            throw new IllegalStateException("WAL consumed query interrupted", e);
        } catch (ExecutionException e) {
            pending.remove(correlationId);
            throw new IllegalStateException("WAL consumed query failed", e.getCause());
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
                WalConsumedQueryCodec.Response response =
                        WalConsumedQueryCodec.decodeResponse(payload);
                CompletableFuture<WalConsumedQueryCodec.Response> future =
                        pending.remove(response.correlationId());
                if (future != null) {
                    future.complete(response);
                }
            } catch (RuntimeException e) {
                LOG.log(Level.WARNING, "failed to decode WAL consumed query response", e);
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
        for (CompletableFuture<WalConsumedQueryCodec.Response> future : pending.values()) {
            future.completeExceptionally(
                    new IllegalStateException("WAL consumed query client closed"));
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
