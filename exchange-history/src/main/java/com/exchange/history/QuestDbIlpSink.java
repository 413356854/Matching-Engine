package com.exchange.history;

import com.exchange.common.history.HistoryEvent;
import com.exchange.common.history.HistorySink;
import com.exchange.common.history.HistoryStats;
import com.exchange.wal.metrics.QueueMetrics;
import com.exchange.wal.metrics.QueueMetricsRegistry;
import com.lmax.disruptor.BlockingWaitStrategy;
import com.lmax.disruptor.dsl.Disruptor;
import com.lmax.disruptor.InsufficientCapacityException;
import com.lmax.disruptor.RingBuffer;
import com.lmax.disruptor.TimeoutException;
import com.lmax.disruptor.dsl.ProducerType;
import java.io.IOException;
import java.io.OutputStream;
import java.lang.System.Logger;
import java.lang.System.Logger.Level;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.LockSupport;

/**
 * QuestDB 历史写入器：ILP/TCP 异步批量写入。
 *
 * <p>生产者（撮合/账户线程）只做一次 {@code tryNext + 填字段 + publish}，编码与网络发送在
 * 独立守护线程完成；队列满直接丢弃并计数，绝不反压撮合。连接断开时按退避重连，
 * 失败批次整批丢弃（WAL 是权威源，历史库允许缺口，缺口可通过重放 WAL 补齐）。</p>
 */
public final class QuestDbIlpSink implements HistorySink, QueueMetrics {

    private static final Logger LOG = System.getLogger(QuestDbIlpSink.class.getName());
    private static final int MAX_BATCH_CHARS = 512 * 1024;

    private final QuestDbConfig config;
    private final IlpEncoder encoder;
    private final Disruptor<HistoryEvent> disruptor;
    private final RingBuffer<HistoryEvent> ringBuffer;
    private final long flushIntervalNanos;

    private final StringBuilder batch = new StringBuilder(64 * 1024);
    private final String metricName = "history-questdb";
    private int batchRows;
    private long lastFlushNanos = System.nanoTime();
    private long nextConnectNanos;

    private Socket socket;
    private OutputStream out;

    private volatile long processedSequence = -1L;
    private volatile boolean closed;

    private final AtomicLong enqueued = new AtomicLong();
    private final AtomicLong dropped = new AtomicLong();
    private final AtomicLong sent = new AtomicLong();
    private final AtomicLong failed = new AtomicLong();
    private final AtomicLong reconnects = new AtomicLong();
    private final AtomicLong eventIds = new AtomicLong();

    public QuestDbIlpSink(QuestDbConfig config) {
        this.config = config;
        this.encoder = new IlpEncoder(config);
        this.flushIntervalNanos = config.flushIntervalMs() * 1_000_000L;
        int capacity = Integer.highestOneBit(Math.max(1_024, config.queueCapacity()));
        this.disruptor = new Disruptor<>(
                HistoryEvent::new,
                capacity,
                runnable -> {
                    Thread thread = new Thread(runnable, "history-questdb-writer");
                    thread.setDaemon(true);
                    return thread;
                },
                ProducerType.MULTI,
                new BlockingWaitStrategy());
        this.disruptor.handleEventsWith(this::onEvent);
        this.ringBuffer = disruptor.getRingBuffer();
        this.disruptor.start();
        QueueMetricsRegistry.register(this);
        LOG.log(Level.INFO, "history sink started: ilp={0}:{1} queue={2} batch={3} flushMs={4}",
                config.host(), config.ilpPort(), capacity, config.batchSize(), config.flushIntervalMs());
    }

    /** 按配置决定是否真正启用；未启用时返回零开销的 {@link HistorySink#NOOP}。 */
    public static HistorySink create(QuestDbConfig config) {
        return config.enabled() ? new QuestDbIlpSink(config) : HistorySink.NOOP;
    }

    @Override
    public boolean enabled() {
        return true;
    }

    @Override
    public void onTrade(
            long tradeId,
            int symbolId,
            long price,
            long quantity,
            long amount,
            long takerOrderId,
            long makerOrderId,
            byte takerSide,
            long executedAtMicros) {
        long sequence;
        try {
            sequence = ringBuffer.tryNext();
        } catch (InsufficientCapacityException e) {
            dropped.incrementAndGet();
            return;
        }
        try {
            HistoryEvent event = ringBuffer.get(sequence);
            event.kind = HistoryEvent.TRADE;
            event.tsMicros = executedAtMicros;
            event.tradeId = tradeId;
            event.symbolId = symbolId;
            event.price = price;
            event.quantity = quantity;
            event.amount = amount;
            event.takerOrderId = takerOrderId;
            event.makerOrderId = makerOrderId;
            event.takerSide = takerSide;
        } finally {
            ringBuffer.publish(sequence);
        }
        enqueued.incrementAndGet();
    }

    @Override
    public void onOrder(
            long orderId,
            long userId,
            int symbolId,
            byte side,
            byte status,
            long price,
            long quantity,
            long filledQuantity,
            long remainingQuantity,
            long createdAtMicros,
            long updatedAtMicros) {
        long sequence;
        try {
            sequence = ringBuffer.tryNext();
        } catch (InsufficientCapacityException e) {
            dropped.incrementAndGet();
            return;
        }
        try {
            HistoryEvent event = ringBuffer.get(sequence);
            event.kind = HistoryEvent.ORDER;
            event.tsMicros = createdAtMicros;
            event.orderId = orderId;
            event.userId = userId;
            event.symbolId = symbolId;
            event.side = side;
            event.status = status;
            event.price = price;
            event.quantity = quantity;
            event.filledQuantity = filledQuantity;
            event.remainingQuantity = remainingQuantity;
            event.updatedAtMicros = updatedAtMicros;
        } finally {
            ringBuffer.publish(sequence);
        }
        enqueued.incrementAndGet();
    }

    @Override
    public void onReject(
            long orderId,
            long userId,
            int symbolId,
            byte side,
            byte reason,
            long price,
            long quantity,
            long failedAtMicros) {
        long sequence;
        try {
            sequence = ringBuffer.tryNext();
        } catch (InsufficientCapacityException e) {
            dropped.incrementAndGet();
            return;
        }
        try {
            HistoryEvent event = ringBuffer.get(sequence);
            event.kind = HistoryEvent.REJECT;
            event.tsMicros = failedAtMicros;
            event.orderId = orderId;
            event.userId = userId;
            event.symbolId = symbolId;
            event.side = side;
            event.reason = reason;
            event.price = price;
            event.quantity = quantity;
        } finally {
            ringBuffer.publish(sequence);
        }
        enqueued.incrementAndGet();
    }

    @Override
    public void onFundsFlow(
            long userId,
            int accountId,
            byte op,
            long orderId,
            long tradeId,
            long amount,
            long availableAfter,
            long frozenAfter,
            long occurredAtMicros) {
        long sequence;
        try {
            sequence = ringBuffer.tryNext();
        } catch (InsufficientCapacityException e) {
            dropped.incrementAndGet();
            return;
        }
        try {
            HistoryEvent event = ringBuffer.get(sequence);
            event.kind = HistoryEvent.FUNDS;
            event.tsMicros = occurredAtMicros;
            event.eventId = eventIds.incrementAndGet();
            event.userId = userId;
            event.accountId = accountId;
            event.op = op;
            event.orderId = orderId;
            event.tradeId = tradeId;
            event.amount = amount;
            event.availableAfter = availableAfter;
            event.frozenAfter = frozenAfter;
        } finally {
            ringBuffer.publish(sequence);
        }
        enqueued.incrementAndGet();
    }

    @Override
    public void onBatch(List<HistoryEvent> events) {
        if (events == null || events.isEmpty()) {
            return;
        }
        for (HistoryEvent event : events) {
            if (event == null) {
                throw new IllegalArgumentException("history event must not be null");
            }
            switch (event.kind) {
                case HistoryEvent.TRADE -> onTrade(
                        event.tradeId, event.symbolId, event.price, event.quantity, event.amount,
                        event.takerOrderId, event.makerOrderId, event.takerSide, event.tsMicros);
                case HistoryEvent.ORDER -> onOrder(
                        event.orderId, event.userId, event.symbolId, event.side, event.status,
                        event.price, event.quantity, event.filledQuantity, event.remainingQuantity,
                        event.tsMicros, event.updatedAtMicros);
                case HistoryEvent.REJECT -> onReject(
                        event.orderId, event.userId, event.symbolId, event.side, event.reason,
                        event.price, event.quantity, event.tsMicros);
                case HistoryEvent.FUNDS -> onFundsFlow(
                        event.userId, event.accountId, event.op, event.orderId, event.tradeId,
                        event.amount, event.availableAfter, event.frozenAfter, event.tsMicros);
                default -> throw new IllegalArgumentException(
                        "unsupported history event kind: " + event.kind);
            }
        }
    }

    /** 发送 FLUSH 标记并等待消费线程处理完（有超时，失败不影响调用方）。 */
    @Override
    public void flush() {
        if (closed) {
            return;
        }
        long deadline = System.nanoTime() + 2_000_000_000L;
        long sequence = -1L;
        while (sequence < 0L && System.nanoTime() < deadline) {
            try {
                sequence = ringBuffer.tryNext();
            } catch (InsufficientCapacityException e) {
                LockSupport.parkNanos(200L);
            }
        }
        if (sequence < 0L) {
            return;
        }
        try {
            ringBuffer.get(sequence).kind = HistoryEvent.FLUSH;
        } finally {
            ringBuffer.publish(sequence);
        }
        long waitUntil = System.nanoTime() + 2_000_000_000L;
        while (processedSequence < sequence && System.nanoTime() < waitUntil) {
            LockSupport.parkNanos(200L);
        }
    }

    @Override
    public HistoryStats stats() {
        return new HistoryStats(
                enqueued.get(), dropped.get(), sent.get(), failed.get(), reconnects.get());
    }

    @Override
    public synchronized void close() {
        if (closed) {
            return;
        }
        QueueMetricsRegistry.unregister(metricName);
        flush();
        closed = true;
        try {
            disruptor.shutdown(3L, TimeUnit.SECONDS);
        } catch (TimeoutException e) {
            disruptor.halt();
        }
        closeSocket();
        LOG.log(Level.INFO, "history sink closed: {0}", stats());
    }

    @Override
    public String name() {
        return metricName;
    }

    @Override
    public long size() {
        long cursor = ringBuffer.getCursor();
        long minimum = ringBuffer.getMinimumGatingSequence();
        return minimum < 0L ? cursor + 1L : Math.max(0L, cursor - minimum);
    }

    @Override
    public int capacity() {
        return ringBuffer.getBufferSize();
    }

    private void onEvent(HistoryEvent event, long sequence, boolean endOfBatch) {
        if (event.kind == HistoryEvent.FLUSH) {
            flushBatch();
            processedSequence = sequence;
            return;
        }
        encoder.encode(event, batch);
        batchRows++;
        boolean due = batchRows >= config.batchSize()
                || batch.length() >= MAX_BATCH_CHARS
                || endOfBatch
                || System.nanoTime() - lastFlushNanos >= flushIntervalNanos;
        if (due) {
            flushBatch();
        }
        processedSequence = sequence;
    }

    private void flushBatch() {
        if (batchRows == 0) {
            lastFlushNanos = System.nanoTime();
            return;
        }
        if (ensureConnected()) {
            try {
                out.write(batch.toString().getBytes(StandardCharsets.UTF_8));
                out.flush();
                sent.addAndGet(batchRows);
            } catch (IOException e) {
                failed.incrementAndGet();
                LOG.log(Level.WARNING, "history batch failed, dropping {0} rows: {1}",
                        batchRows, e.getMessage());
                closeSocket();
            }
        }
        batch.setLength(0);
        batchRows = 0;
        lastFlushNanos = System.nanoTime();
    }

    private boolean ensureConnected() {
        Socket current = socket;
        if (current != null && !current.isClosed()) {
            return true;
        }
        long now = System.nanoTime();
        if (now < nextConnectNanos) {
            return false;
        }
        try {
            Socket fresh = new Socket();
            fresh.connect(new InetSocketAddress(config.host(), config.ilpPort()),
                    config.connectTimeoutMs());
            fresh.setTcpNoDelay(true);
            fresh.setKeepAlive(true);
            socket = fresh;
            out = fresh.getOutputStream();
            reconnects.incrementAndGet();
            LOG.log(Level.INFO, "history connected: {0}:{1}", config.host(), config.ilpPort());
            return true;
        } catch (IOException e) {
            failed.incrementAndGet();
            nextConnectNanos = now + config.reconnectBackoffMs() * 1_000_000L;
            LOG.log(Level.WARNING, "history connect failed ({0}:{1}): {2}",
                    config.host(), config.ilpPort(), e.getMessage());
            return false;
        }
    }

    private void closeSocket() {
        Socket current = socket;
        socket = null;
        out = null;
        if (current != null) {
            try {
                current.close();
            } catch (IOException ignored) {
                // best effort
            }
        }
    }
}
