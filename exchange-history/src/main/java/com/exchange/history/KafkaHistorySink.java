package com.exchange.history;

import com.exchange.common.history.HistoryEvent;
import com.exchange.common.history.HistorySink;
import com.exchange.common.history.HistoryStats;
import com.exchange.wal.metrics.QueueMetrics;
import com.exchange.wal.metrics.QueueMetricsRegistry;
import com.lmax.disruptor.BlockingWaitStrategy;
import com.lmax.disruptor.InsufficientCapacityException;
import com.lmax.disruptor.RingBuffer;
import com.lmax.disruptor.TimeoutException;
import com.lmax.disruptor.dsl.Disruptor;
import com.lmax.disruptor.dsl.ProducerType;
import java.lang.System.Logger;
import java.lang.System.Logger.Level;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.LockSupport;

/**
 * 历史事件 Kafka 出口（过渡方案）。
 *
 * <p>Order/Account 热路径只做预分配槽位填充与发布；Kafka 编码和发送在独立线程完成，
 * 队列满时丢弃并计数，不阻塞撮合/结算。订单快照（{@code onOrder}）当前不再由 OrderService
 * 逐条调用，接口保留给后续影子状态全量备份。</p>
 */
public final class KafkaHistorySink implements HistorySink, QueueMetrics {

    private static final Logger LOG = System.getLogger(KafkaHistorySink.class.getName());
    private static final String METRIC_NAME = "history-kafka";

    private final KafkaHistoryConfig config;
    private final HistoryTransport transport;
    private final Disruptor<HistoryEvent> disruptor;
    private final RingBuffer<HistoryEvent> ringBuffer;

    private final AtomicLong enqueued = new AtomicLong();
    private final AtomicLong dropped = new AtomicLong();
    private final AtomicLong sent = new AtomicLong();
    private final AtomicLong failed = new AtomicLong();
    private final AtomicLong eventIds = new AtomicLong();
    private final HistoryTransport.SendCallback sendCallback = error -> {
        if (error != null) {
            recordFailure(error, "send");
        } else {
            sent.incrementAndGet();
        }
    };

    private volatile long processedSequence = -1L;
    private volatile boolean closed;

    public KafkaHistorySink(KafkaHistoryConfig config) {
        this(config, new KafkaHistoryTransport(config));
    }

    KafkaHistorySink(KafkaHistoryConfig config, HistoryTransport transport) {
        this.config = config;
        this.transport = transport;
        int capacity = Integer.highestOneBit(Math.max(1_024, config.queueCapacity()));
        this.disruptor = new Disruptor<>(
                HistoryEvent::new,
                capacity,
                runnable -> {
                    Thread thread = new Thread(runnable, "history-kafka-writer");
                    thread.setDaemon(true);
                    return thread;
                },
                ProducerType.MULTI,
                new BlockingWaitStrategy());
        this.disruptor.handleEventsWith(this::onEvent);
        this.ringBuffer = disruptor.getRingBuffer();
        this.disruptor.start();
        QueueMetricsRegistry.register(this);
        LOG.log(Level.INFO, "history kafka sink started: topic={0} bootstrap={1} queue={2}",
                config.topic(), config.bootstrapServers(), capacity);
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
            event.updatedAtMicros = updatedAtMicros;
            event.orderId = orderId;
            event.userId = userId;
            event.symbolId = symbolId;
            event.side = side;
            event.status = status;
            event.price = price;
            event.quantity = quantity;
            event.filledQuantity = filledQuantity;
            event.remainingQuantity = remainingQuantity;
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
                enqueued.get(), dropped.get(), sent.get(), failed.get(), 0L);
    }

    @Override
    public synchronized void close() {
        if (closed) {
            return;
        }
        QueueMetricsRegistry.unregister(METRIC_NAME);
        flush();
        closed = true;
        try {
            disruptor.shutdown(3L, TimeUnit.SECONDS);
        } catch (TimeoutException e) {
            disruptor.halt();
        }
        transport.close();
        LOG.log(Level.INFO, "history kafka sink closed: {0}", stats());
    }

    @Override
    public String name() {
        return METRIC_NAME;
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
            try {
                transport.flush();
            } catch (RuntimeException e) {
                recordFailure(e, "flush");
            }
            processedSequence = sequence;
            return;
        }
        try {
            transport.send(
                    config.topic(),
                    eventKey(event),
                    HistoryEventCodec.encode(event),
                    sendCallback);
        } catch (RuntimeException e) {
            recordFailure(e, "enqueue");
        }
        processedSequence = sequence;
    }

    private void recordFailure(Throwable error, String context) {
        long count = failed.incrementAndGet();
        if (count == 1L || count % 1_000L == 0L) {
            LOG.log(Level.WARNING,
                    "history kafka " + context + " failed (failures=" + count + ")", error);
        }
    }

    private static String eventKey(HistoryEvent event) {
        long id = switch (event.kind) {
            case HistoryEvent.TRADE -> event.tradeId;
            case HistoryEvent.ORDER, HistoryEvent.REJECT -> event.orderId;
            case HistoryEvent.FUNDS -> event.userId;
            default -> 0L;
        };
        return event.kind + ":" + id;
    }
}
