package com.exchange.websocket.service;

import com.exchange.common.kline.KlineInterval;
import com.exchange.common.kline.KlineSnapshot;
import com.exchange.common.rpc.KlineSnapshotCodec;
import com.exchange.transport.aeron.AeronIdleStrategies;
import io.aeron.Aeron;
import io.aeron.FragmentAssembler;
import io.aeron.Subscription;
import java.lang.System.Logger;
import java.lang.System.Logger.Level;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import org.agrona.DirectBuffer;
import org.agrona.concurrent.IdleStrategy;

/**
 * websocket 模块的最新 K 线队列消费者：订阅 {@code kline-aeron}（默认 Stream 1900），
 * 逐条解码 {@link KlineSnapshotCodec} 消息并写入 {@link KlineSnapshotCache}。
 *
 * <p>单消费者线程轮询订阅，使用 {@link FragmentAssembler} 兼容分片；非法消息只计数并记录
 * 日志，不中断消费线程。marketdata 发布端为非阻塞 offer，消费变慢不会反压行情聚合线程。</p>
 */
public final class KlineSnapshotConsumer implements AutoCloseable {

    private static final Logger LOG =
            System.getLogger(KlineSnapshotConsumer.class.getName());
    private static final int POLL_FRAGMENTS = 256;

    private final int streamId;
    private final Subscription subscription;
    private final FragmentAssembler assembler;
    private final KlineSnapshotCache cache;
    private final Thread thread;
    private final AtomicLong snapshots = new AtomicLong();
    private final AtomicLong decodeErrors = new AtomicLong();
    private final AtomicBoolean started = new AtomicBoolean();
    private final AtomicBoolean closed = new AtomicBoolean();
    private volatile boolean running = true;
    private volatile int lastSymbolId = -1;
    private volatile KlineInterval lastInterval;
    private volatile long lastBucketStartMicros;
    private volatile long lastPosition = -1L;

    public KlineSnapshotConsumer(
            Aeron aeron, String channel, int streamId, KlineSnapshotCache cache) {
        if (aeron == null) {
            throw new IllegalArgumentException("aeron must not be null");
        }
        if (channel == null || channel.isBlank()) {
            throw new IllegalArgumentException("channel must not be blank");
        }
        if (streamId <= 0) {
            throw new IllegalArgumentException("streamId must be > 0: " + streamId);
        }
        if (cache == null) {
            throw new IllegalArgumentException("cache must not be null");
        }
        this.streamId = streamId;
        this.cache = cache;
        this.subscription = aeron.addSubscription(channel, streamId);
        this.assembler = new FragmentAssembler(
                (buffer, offset, length, header) ->
                        onMessage(buffer, offset, length, header.position()));
        this.thread = new Thread(this::run, "kline-snapshot-consumer");
        this.thread.setDaemon(true);
    }

    public void start() {
        if (closed.get()) {
            throw new IllegalStateException("kline snapshot consumer is closed");
        }
        if (started.compareAndSet(false, true)) {
            thread.start();
        }
    }

    private void run() {
        IdleStrategy idle = AeronIdleStrategies.create();
        while (running) {
            int fragments = 0;
            try {
                fragments = subscription.poll(assembler, POLL_FRAGMENTS);
            } catch (RuntimeException e) {
                if (running) {
                    decodeErrors.incrementAndGet();
                    LOG.log(Level.ERROR, "kline snapshot consumer poll failed", e);
                }
            }
            idle.idle(fragments);
        }
    }

    private void onMessage(DirectBuffer buffer, int offset, int length, long position) {
        if (length <= 0) {
            return;
        }
        byte[] payload = new byte[length];
        buffer.getBytes(offset, payload);
        KlineSnapshot snapshot;
        try {
            snapshot = KlineSnapshotCodec.decode(payload);
        } catch (RuntimeException e) {
            decodeErrors.incrementAndGet();
            LOG.log(Level.ERROR, "kline snapshot consumer: invalid message", e);
            return;
        }
        try {
            cache.update(snapshot);
        } catch (RuntimeException e) {
            decodeErrors.incrementAndGet();
            LOG.log(Level.ERROR, "kline snapshot consumer: cache update failed", e);
            return;
        }
        snapshots.incrementAndGet();
        lastSymbolId = snapshot.symbolId();
        lastInterval = snapshot.interval();
        lastBucketStartMicros = snapshot.bucketStartMicros();
        lastPosition = position;
    }

    public int streamId() {
        return streamId;
    }

    public long snapshotsReceived() {
        return snapshots.get();
    }

    public long decodeErrors() {
        return decodeErrors.get();
    }

    /** 供 websocket 服务 HTTP 观测当前消费进度与最近一条 K 线快照。 */
    public String statusJson() {
        StringBuilder json = new StringBuilder(256);
        json.append("{\"stream\":").append(streamId)
                .append(",\"snapshots\":").append(snapshots.get())
                .append(",\"decodeErrors\":").append(decodeErrors.get());
        if (lastSymbolId > 0) {
            json.append(",\"lastSymbolId\":").append(lastSymbolId)
                    .append(",\"lastInterval\":\"").append(lastInterval.label()).append('"')
                    .append(",\"lastBucketStartMicros\":").append(lastBucketStartMicros)
                    .append(",\"lastPosition\":").append(lastPosition);
        }
        json.append('}');
        return json.toString();
    }

    @Override
    public void close() {
        if (!closed.compareAndSet(false, true)) {
            return;
        }
        running = false;
        if (started.get()) {
            try {
                thread.join(3_000L);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
        try {
            subscription.close();
        } catch (RuntimeException ignored) {
            // best effort
        }
    }
}
