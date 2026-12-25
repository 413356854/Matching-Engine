package com.exchange.marketdata.stream;

import com.exchange.common.market.MarketDataTick;
import com.exchange.common.rpc.MarketDataTickCodec;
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
 * 行情模块的行情队列消费者：订阅共享的 {@code marketdata-tick-aeron}（默认 Stream 1700），
 * 逐条解码 {@link MarketDataTickCodec} 消息并交给 {@link MarketDataTickHandler}。
 *
 * <p>只做消息接收/解码/分发；K 线聚合由注入的 {@link MarketDataTickHandler}（默认
 * {@code KlineService}）完成。单消费者线程轮询订阅，使用 {@link FragmentAssembler}
 * 兼容分片，并把消息的 Aeron 位置一并交给 handler 作为幂等水位；非法消息只计数并记录日志，
 * 不中断消费线程。</p>
 */
public final class MarketDataTickConsumer implements AutoCloseable {

    private static final Logger LOG = System.getLogger(MarketDataTickConsumer.class.getName());
    private static final int POLL_FRAGMENTS = 256;

    private final int streamId;
    private final Subscription subscription;
    private final FragmentAssembler assembler;
    private final MarketDataTickHandler handler;
    private final Thread thread;
    private final AtomicLong ticks = new AtomicLong();
    private final AtomicLong decodeErrors = new AtomicLong();
    private final AtomicLong handlerErrors = new AtomicLong();
    private final AtomicBoolean started = new AtomicBoolean();
    private final AtomicBoolean closed = new AtomicBoolean();
    private volatile boolean running = true;
    private volatile int lastSlot = -1;
    private volatile int lastSymbolId = -1;
    private volatile long lastTimestampMicros;
    private volatile long lastClosePrice;
    private volatile long lastPosition = -1L;

    public MarketDataTickConsumer(
            Aeron aeron,
            String channel,
            int streamId,
            MarketDataTickHandler handler) {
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
        this.handler = handler == null ? (slot, position, tick) -> { } : handler;
        this.subscription = aeron.addSubscription(channel, streamId);
        this.assembler = new FragmentAssembler(
                (buffer, offset, length, header) ->
                        onMessage(buffer, offset, length, header.position()));
        this.thread = new Thread(this::run, "marketdata-tick-consumer");
        this.thread.setDaemon(true);
    }

    public void start() {
        if (closed.get()) {
            throw new IllegalStateException("marketdata tick consumer is closed");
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
                    LOG.log(Level.ERROR, "marketdata tick consumer poll failed", e);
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
        MarketDataTickCodec.Decoded decoded;
        try {
            decoded = MarketDataTickCodec.decode(payload);
        } catch (RuntimeException e) {
            decodeErrors.incrementAndGet();
            LOG.log(Level.ERROR, "marketdata tick consumer: invalid market data tick", e);
            return;
        }
        MarketDataTick tick = decoded.tick();
        ticks.incrementAndGet();
        lastSlot = decoded.slot();
        lastSymbolId = tick.symbolId();
        lastTimestampMicros = tick.timestampMicros();
        lastClosePrice = tick.closePrice();
        lastPosition = position;
        try {
            handler.onTick(decoded.slot(), position, tick);
        } catch (RuntimeException e) {
            handlerErrors.incrementAndGet();
            LOG.log(Level.ERROR,
                    "marketdata tick handler failed: slot=" + decoded.slot()
                            + " position=" + position
                            + " symbolId=" + tick.symbolId(), e);
        }
    }

    public int streamId() {
        return streamId;
    }

    public long ticksReceived() {
        return ticks.get();
    }

    public long decodeErrors() {
        return decodeErrors.get();
    }

    public long handlerErrors() {
        return handlerErrors.get();
    }

    /** 供 marketdata 服务 HTTP 观测当前消费进度与最近一条行情。 */
    public String statusJson() {
        StringBuilder json = new StringBuilder(256);
        json.append("{\"stream\":").append(streamId)
                .append(",\"ticks\":").append(ticks.get())
                .append(",\"decodeErrors\":").append(decodeErrors.get())
                .append(",\"handlerErrors\":").append(handlerErrors.get());
        if (lastSymbolId > 0) {
            json.append(",\"lastSlot\":").append(lastSlot)
                    .append(",\"lastPosition\":").append(lastPosition)
                    .append(",\"lastSymbolId\":").append(lastSymbolId)
                    .append(",\"lastTimestampMicros\":").append(lastTimestampMicros)
                    .append(",\"lastClosePrice\":").append(lastClosePrice);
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
