package com.me.order.mq.aeron;

import com.me.aeron.PendingOffer;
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
 * 下单冻结账单的单线程 FIFO 发送器。
 *
 * <p>冻结 linkSeq 在 {@code orderLock} 内按输入 record 分配，账户侧按 linkSeq
 * 去重并期望 2002 顺序到达。下单入口锁按分区拆分后，两个 order-command consumer
 * 可以在锁外并发执行 {@code runOffers}，导致高 linkSeq 先到、低 linkSeq 被账户当
 * 重复丢弃。这里把锁内准备好的纯数据 {@link PendingOffer} 按分配顺序入队，单线程按
 * FIFO 调用 {@link OrderFreezeOfferHandler#offerFreeze}（实现在
 * {@code OrderOperationServiceImpl}）：业务线程只入队（队列满时背压），Aeron 发送
 * 顺序与 linkSeq 严格一致。
 *
 * <p>phase=58：晚于 Aeron media driver / 各发布器（55、56），早于 Kafka 消费者（100）。
 */
@Component
public final class OrderFreezeOfferSender implements SmartLifecycle {

    private static final Logger log = LoggerFactory.getLogger(OrderFreezeOfferSender.class);

    private static final int QUEUE_CAPACITY = 1024;
    private static final long STOP_TIMEOUT_SECONDS = 5;

    private final ArrayBlockingQueue<PendingOffer> queue =
            new ArrayBlockingQueue<>(QUEUE_CAPACITY);
    private final QueueBacklogStats queues;
    private final FatalState fatalState;
    private final AtomicBoolean running = new AtomicBoolean();
    private volatile OrderFreezeOfferHandler handler;
    private volatile Thread thread;

    public OrderFreezeOfferSender(FatalState fatalState, QueueBacklogStats queues) {
        this.fatalState = fatalState;
        this.queues = queues;
        queues.registerFifo(QueueBacklogStats.FIFO_FREEZE_SENDER, queue);
    }

    /** 由 {@code OrderOperationServiceImpl} 在初始化时注册业务发送方法。 */
    public void setHandler(OrderFreezeOfferHandler handler) {
        this.handler = handler;
    }

    /**
     * 在 {@code orderLock} 内调用：按 linkSeq 分配顺序把本批冻结 offer 放入 FIFO。
     * 队列满时阻塞形成背压；不在此等待 Aeron 发送。
     */
    public void enqueue(List<PendingOffer> offers) {
        if (!running.get() || fatalState.isFatal()) {
            throw new IllegalStateException("order freeze offer sender is not running");
        }
        for (PendingOffer offer : offers) {
            if (offer == null) {
                continue;
            }
            try {
                queue.put(offer);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException(
                        "interrupted while enqueueing order freeze offer", e);
            }
        }
    }

    @Override
    public void start() {
        if (!running.compareAndSet(false, true)) {
            return;
        }
        Thread sender = new Thread(this::sendLoop, "order-freeze-sender");
        sender.setDaemon(true);
        thread = sender;
        sender.start();
        log.debug("order freeze offer sender started: queueCapacity={}", QUEUE_CAPACITY);
    }

    private void sendLoop() {
        while (running.get() && !Thread.currentThread().isInterrupted()) {
            PendingOffer offer;
            try {
                offer = queue.take();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            }
            try {
                OrderFreezeOfferHandler offerHandler = handler;
                if (offerHandler == null) {
                    throw new IllegalStateException("order freeze offer handler is not registered");
                }
                offerHandler.offerFreeze(offer);
            } catch (RuntimeException e) {
                fatalState.markFatal("order-freeze-sender", e);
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
        log.debug("order freeze offer sender stopped");
    }

    @Override
    public boolean isRunning() {
        return running.get();
    }

    @Override
    public int getPhase() {
        // 晚于各 Aeron 发布器（56）启动，早于 Kafka 消费者（100）启动/停止。
        return 58;
    }
}
