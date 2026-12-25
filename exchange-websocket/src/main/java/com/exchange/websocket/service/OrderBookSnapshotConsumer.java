package com.exchange.websocket.service;

import com.exchange.common.market.OrderBookSnapshot;
import com.exchange.common.rpc.OrderBookSnapshotCodec;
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
 * websocket 模块的盘口快照队列消费者：订阅 {@code orderbook-aeron}（默认 Stream 1800），
 * 逐条解码 {@link OrderBookSnapshotCodec} 消息并交给 {@link OrderBookSnapshotHandler}
 * （默认写入 {@link OrderBookSnapshotCache}）。
 *
 * <p>单消费者线程轮询订阅，使用 {@link FragmentAssembler} 兼容分片；非法消息只计数并记录日志，
 * 不中断消费线程。与撮合主链路之间只有一条单向 Aeron 队列，消费变慢不会阻塞撮合线程的
 * 写入（发布端背压仅影响盘口推送）。</p>
 */
public final class OrderBookSnapshotConsumer implements AutoCloseable {

    private static final Logger LOG =
            System.getLogger(OrderBookSnapshotConsumer.class.getName());
    private static final int POLL_FRAGMENTS = 256;

    private final int streamId;
    private final Subscription subscription;
    private final FragmentAssembler assembler;
    private final OrderBookSnapshotHandler handler;
    private final Thread thread;
    private final AtomicLong snapshots = new AtomicLong();
    private final AtomicLong decodeErrors = new AtomicLong();
    private final AtomicLong handlerErrors = new AtomicLong();
    private final AtomicBoolean started = new AtomicBoolean();
    private final AtomicBoolean closed = new AtomicBoolean();
    private volatile boolean running = true;
    private volatile int lastSlot = -1;
    private volatile int lastSymbolId = -1;
    private volatile long lastVersion = -1L;
    private volatile long lastTimestampMicros;
    private volatile long lastPosition = -1L;

    public OrderBookSnapshotConsumer(
            Aeron aeron,
            String channel,
            int streamId,
            OrderBookSnapshotHandler handler) {
        if (aeron == null) {
            throw new IllegalArgumentException("aeron must not be null");
        }
        if (channel == null || channel.isBlank()) {
            throw new IllegalArgumentException("channel must not be blank");
        }
        if (streamId <= 0) {
            throw new IllegalArgumentException("streamId must be > 0: " + streamId);
        }
        this.streamId = streamId;
        this.handler = handler == null ? (slot, position, snapshot) -> { } : handler;
        this.subscription = aeron.addSubscription(channel, streamId);
        this.assembler = new FragmentAssembler(
                (buffer, offset, length, header) ->
                        onMessage(buffer, offset, length, header.position()));
        this.thread = new Thread(this::run, "orderbook-snapshot-consumer");
        this.thread.setDaemon(true);
    }

    public void start() {
        if (closed.get()) {
            throw new IllegalStateException("order book snapshot consumer is closed");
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
                    LOG.log(Level.ERROR, "order book snapshot consumer poll failed", e);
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
        OrderBookSnapshotCodec.Decoded decoded;
        try {
            decoded = OrderBookSnapshotCodec.decode(payload);
        } catch (RuntimeException e) {
            decodeErrors.incrementAndGet();
            LOG.log(Level.ERROR, "order book snapshot consumer: invalid snapshot message", e);
            return;
        }
        OrderBookSnapshot snapshot = decoded.snapshot();
        snapshots.incrementAndGet();
        lastSlot = decoded.slot();
        lastSymbolId = snapshot.symbolId();
        lastVersion = snapshot.version();
        lastTimestampMicros = snapshot.timestampMicros();
        lastPosition = position;
        try {
            handler.onSnapshot(decoded.slot(), position, snapshot);
        } catch (RuntimeException e) {
            handlerErrors.incrementAndGet();
            LOG.log(Level.ERROR,
                    "order book snapshot handler failed: slot=" + decoded.slot()
                            + " position=" + position
                            + " symbolId=" + snapshot.symbolId(), e);
        }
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

    public long handlerErrors() {
        return handlerErrors.get();
    }

    /** 供 websocket 服务 HTTP 观测当前消费进度与最近一条盘口快照。 */
    public String statusJson() {
        StringBuilder json = new StringBuilder(256);
        json.append("{\"stream\":").append(streamId)
                .append(",\"snapshots\":").append(snapshots.get())
                .append(",\"decodeErrors\":").append(decodeErrors.get())
                .append(",\"handlerErrors\":").append(handlerErrors.get());
        if (lastSymbolId > 0) {
            json.append(",\"lastSlot\":").append(lastSlot)
                    .append(",\"lastPosition\":").append(lastPosition)
                    .append(",\"lastSymbolId\":").append(lastSymbolId)
                    .append(",\"lastVersion\":").append(lastVersion)
                    .append(",\"lastTimestampMicros\":").append(lastTimestampMicros);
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
