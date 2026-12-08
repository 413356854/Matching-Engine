package com.me.order.mq.aeron;

import com.me.aeron.AeronCodec;
import com.me.aeron.AeronIdleStrategies;
import com.me.aeron.AeronMediaDriver;
import com.me.aeron.AeronProperties;
import com.me.kafka.FatalState;
import com.me.kafka.ModuleCommitPipeline;
import com.me.metrics.QueueBacklogStats;
import com.me.order.service.OrderOperationService;
import com.me.order.service.OrderSeqWatermarks;
import com.me.shared.event.AeronFreezeResultBatch;
import io.aeron.FragmentAssembler;
import io.aeron.Subscription;
import io.aeron.logbuffer.Header;
import java.util.concurrent.TimeUnit;
import org.agrona.CloseHelper;
import org.agrona.DirectBuffer;
import org.agrona.concurrent.IdleStrategy;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.SmartLifecycle;
import org.springframework.stereotype.Component;

/**
 * 委托模块的冻结回执 Aeron 消费者。
 *
 * <p>订阅账户 → 委托的冻结回执 stream，解出 {@link AeronFreezeResultBatch}；按到达顺序
 * 做 linkSeq 去重后交给 {@link OrderFreezeAckDispatcher}，由 8 个按 symbol 哈希的
 * Disruptor 并行撮合。同一 symbol 固定进入同一 ring，保持顺序；不同 symbol 并行。
 *
 * <p>Aeron 收取仍是单线程，接收水位由 dispatcher 的连续完成序列器推进。
 *
 * <p>phase=60：晚于 media driver（55）和模块提交管线（50），早于 Kafka 消费者（100）。
 */
@Component
@ConditionalOnProperty(name = "app.kafka.enabled", havingValue = "true", matchIfMissing = true)
public final class OrderFreezeAckAeronPoller implements SmartLifecycle {

    private static final Logger log = LoggerFactory.getLogger(OrderFreezeAckAeronPoller.class);

    private static final int FRAGMENT_LIMIT = 8;
    private static final long STOP_TIMEOUT_SECONDS = 5;

    private final AeronMediaDriver mediaDriver;
    private final AeronProperties properties;
    private final AeronCodec codec;
    private final QueueBacklogStats queues;
    private final OrderQueueGate queueGate;
    private final FatalState fatalState;
    private final OrderFreezeAckDispatcher dispatcher;

    private volatile Subscription subscription;
    private volatile Thread pollerThread;
    private volatile boolean running;

    public OrderFreezeAckAeronPoller(
            AeronMediaDriver mediaDriver,
            AeronProperties properties,
            AeronCodec codec,
            OrderOperationService operationService,
            @Qualifier("orderCommitPipeline") ModuleCommitPipeline commitPipeline,
            QueueBacklogStats queues,
            OrderQueueGate queueGate,
            OrderSeqWatermarks seqWatermarks,
            FatalState fatalState) {
        this.mediaDriver = mediaDriver;
        this.properties = properties;
        this.codec = codec;
        this.queues = queues;
        this.queueGate = queueGate;
        this.fatalState = fatalState;
        this.dispatcher = new OrderFreezeAckDispatcher(
                operationService, commitPipeline, queues, seqWatermarks, fatalState);
    }

    @Override
    public void start() {
        if (running) {
            return;
        }
        dispatcher.start();
        subscription = mediaDriver.aeron().addSubscription(
                properties.channel(), properties.freezeAckStreamId());
        queueGate.bindFreezeAck(subscription);
        queues.registerSubscription(QueueBacklogStats.AERON_FREEZE_ACK, subscription);
        running = true;
        Thread thread = new Thread(this::pollLoop, "aeron-order-freeze-ack-poller");
        thread.setDaemon(true);
        pollerThread = thread;
        thread.start();
        log.debug("order freeze ack aeron poller started: channel={}, streamId={}",
                properties.channel(), properties.freezeAckStreamId());
    }

    private void pollLoop() {
        FragmentAssembler assembler = new FragmentAssembler(this::onFragment);
        IdleStrategy idleStrategy = AeronIdleStrategies.create(properties);
        while (running) {
            try {
                // 队列开关关闭时直接返回 0，不消费任何存量回执；回放完成后由序列号模块打开。
                int fragments = queueGate.pollFreezeAck(assembler, FRAGMENT_LIMIT);
                if (fragments > 0) {
                    idleStrategy.reset();
                } else {
                    idleStrategy.idle();
                }
                if (dispatcher.isFailed()) {
                    running = false;
                }
            } catch (RuntimeException e) {
                if (running) {
                    log.error("order freeze ack aeron poll failed", e);
                }
                idleStrategy.idle();
            }
        }
    }

    private void onFragment(DirectBuffer buffer, int offset, int length, Header header) {
        AeronFreezeResultBatch batch;
        try {
            batch = codec.decodeFreezeResultBatch(buffer, offset, length);
        } catch (RuntimeException e) {
            // 解不出来的 2003 帧无法补投：丢掉会让 recvFreezeAckSeq 永久停在缺号前
            //（订单停在 ACCEPTED、资金被锁、快照永不静止）。直接 fatal，重启后由队列同步
            // 从账户 WAL 回补该帧。
            if (running) {
                log.error("failed to decode aeron freeze ack: length={}", length, e);
                running = false;
                fatalState.markFatal("order-freeze-ack-poller", e);
            }
            return;
        }
        try {
            // ring 满时阻塞在这里，形成 Aeron 订阅背压；顺序检查在 dispatcher 内完成。
            dispatcher.dispatch(batch);
        } catch (RuntimeException e) {
            if (running) {
                // 跳号时 dispatcher 已标记 fatal；其余 dispatch 失败同样不能静默停 poller。
                log.error("order freeze ack dispatch failed: linkSeq={}", batch.linkSeq(), e);
                running = false;
                fatalState.markFatal("order-freeze-ack-poller", e);
            }
        }
    }

    @Override
    public void stop() {
        if (!running) {
            dispatcher.stop();
            return;
        }
        running = false;

        queueGate.unbind();
        Subscription current = subscription;
        subscription = null;
        if (current != null) {
            CloseHelper.quietClose(current);
        }

        Thread thread = pollerThread;
        pollerThread = null;
        if (thread != null) {
            thread.interrupt();
            try {
                thread.join(TimeUnit.SECONDS.toMillis(STOP_TIMEOUT_SECONDS));
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
        dispatcher.stop();
        log.debug("order freeze ack aeron poller stopped");
    }

    @Override
    public boolean isRunning() {
        return running;
    }

    @Override
    public int getPhase() {
        return 60;
    }
}
