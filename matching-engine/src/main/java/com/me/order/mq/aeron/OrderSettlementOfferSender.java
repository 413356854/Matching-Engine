package com.me.order.mq.aeron;

import com.me.kafka.FatalState;
import com.me.metrics.QueueBacklogStats;
import java.util.List;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.atomic.AtomicBoolean;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.SmartLifecycle;
import org.springframework.stereotype.Component;

/**
 * 清算账单（2001 WAL + 2004）的单线程 FIFO 发送器。
 *
 * <p>冻结回执按 symbol 分发到多个 Disruptor 并行处理，settle linkSeq 由多个 handler
 * 分配；账户侧按 linkSeq 去重，必须按分配顺序到达。这里把锁内分配好 linkSeq 的
 * {@link PendingSettlement} 按顺序入队，单线程按 FIFO 调用
 * {@link OrderSettlementOfferHandler#offerSettle} 完成编码与发送；
 * 编码从 handler 线程移到本线程，避免全局 settleSeqLock 内做 Fory 编码。
 *
 * <p>phase=58：晚于各 Aeron 发布器（56），早于 Kafka 消费者（100）。
 */
@Component
public final class OrderSettlementOfferSender implements SmartLifecycle {

    private static final Logger log = LoggerFactory.getLogger(OrderSettlementOfferSender.class);

    private static final int QUEUE_CAPACITY = 1024;
    private static final long STOP_TIMEOUT_SECONDS = 5;

    private final ArrayBlockingQueue<PendingSettlement> queue =
            new ArrayBlockingQueue<>(QUEUE_CAPACITY);
    private final QueueBacklogStats queues;
    private final FatalState fatalState;
    private final AtomicBoolean running = new AtomicBoolean();
    private volatile OrderSettlementOfferHandler handler;
    private volatile Thread thread;

    public OrderSettlementOfferSender(FatalState fatalState, QueueBacklogStats queues) {
        this.fatalState = fatalState;
        this.queues = queues;
        queues.registerFifo(QueueBacklogStats.FIFO_SETTLE_SENDER, queue);
    }

    /** 由 {@code OrderOperationServiceImpl} 在初始化时注册业务发送方法。 */
    public void setHandler(OrderSettlementOfferHandler handler) {
        this.handler = handler;
    }

    /** 在 settleSeqLock 内调用：按 linkSeq 分配顺序入队；队列满时阻塞形成背压。 */
    public void enqueue(List<PendingSettlement> settlements) {
        if (!running.get() || fatalState.isFatal()) {
            throw new IllegalStateException("order settlement offer sender is not running");
        }
        for (PendingSettlement settlement : settlements) {
            if (settlement == null) {
                continue;
            }
            try {
                queue.put(settlement);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException(
                        "interrupted while enqueueing order settlement offer", e);
            }
        }
    }

    @Override
    public void start() {
        if (!running.compareAndSet(false, true)) {
            return;
        }
        Thread sender = new Thread(this::sendLoop, "order-settlement-sender");
        sender.setDaemon(true);
        thread = sender;
        sender.start();
        log.debug("order settlement offer sender started: queueCapacity={}", QUEUE_CAPACITY);
    }

    private void sendLoop() {
        while (running.get() && !Thread.currentThread().isInterrupted()) {
            PendingSettlement settlement;
            try {
                settlement = queue.take();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            }
            try {
                OrderSettlementOfferHandler offerHandler = handler;
                if (offerHandler == null) {
                    throw new IllegalStateException(
                            "order settlement offer handler is not registered");
                }
                offerHandler.offerSettle(settlement);
            } catch (RuntimeException e) {
                fatalState.markFatal("order-settlement-sender", e);
                running.set(false);
            }
        }
    }

    @Override
    public void stop() {
        if (!running.compareAndSet(true, false)) {
            return;
        }
        Thread sender = thread;
        thread = null;
        if (sender != null) {
            sender.interrupt();
            try {
                sender.join(STOP_TIMEOUT_SECONDS * 1000L);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
        log.debug("order settlement offer sender stopped");
    }

    @Override
    public boolean isRunning() {
        return running.get();
    }

    @Override
    public int getPhase() {
        return 58;
    }
}
