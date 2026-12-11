package com.me.order.mq.aeron;

import com.lmax.disruptor.BlockingWaitStrategy;
import com.lmax.disruptor.ExceptionHandler;
import com.lmax.disruptor.RingBuffer;
import com.lmax.disruptor.dsl.Disruptor;
import com.lmax.disruptor.dsl.ProducerType;
import com.me.kafka.BatchOutput;
import com.me.kafka.FatalState;
import com.me.kafka.ModuleCommitPipeline;
import com.me.metrics.QueueBacklogStats;
import com.me.order.service.OrderOperationService;
import com.me.order.service.OrderSeqWatermarks;
import com.me.shared.event.AeronFreezeResultBatch;
import java.util.TreeSet;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * 冻结回执的按 symbol 并行撮合分发器。
 *
 * <p>Aeron 2003 仍由单个 poller 按 linkSeq 顺序收取；poller 把每个回执按 symbol 哈希投入
 * 8 个 Disruptor 之一，每个 ring 单线程按 FIFO 执行
 * {@link OrderOperationService#executeFreezeResultsOrdered}。同一 symbol 的回执始终进入
 * 同一 ring，保持顺序；不同 symbol 的撮合并行（订单簿以 OrderBook 实例为锁）。
 *
 * <p>对标序列顺序仍由 poller 保证：重复检查在 {@link #dispatch} 内按到达顺序执行；
 * 跳号（缺帧）不能再继续投递——{@link OrderSeqWatermarks#recvFreezeAckSeq} 只在连续
 * 前缀上推进，缺一个号会让水位永久停滞、applied 无界增长。dispatch 遇到跳号直接
 * 标记 fatal 并抛出，等待重启后的队列同步回补。接收水位由连续完成序列器推进：
 * handler 可能乱序完成，只有 [lastApplied+1..] 连续完成后才更新
 * {@link OrderSeqWatermarks#observeRecvFreezeAckSeq}，快照等待的水位因此不会
 * 越过尚未应用的 linkSeq。
 */
public final class OrderFreezeAckDispatcher {

    private static final Logger log = LoggerFactory.getLogger(OrderFreezeAckDispatcher.class);

    private static final int RING_COUNT = 8;
    private static final int RING_SIZE = 1024;

    private final OrderOperationService operationService;
    private final ModuleCommitPipeline commitPipeline;
    private final QueueBacklogStats queues;
    private final OrderSeqWatermarks seqWatermarks;
    private final FatalState fatalState;

    private final Disruptor<AckEvent>[] disruptors;
    private final RingBuffer<AckEvent>[] rings;

    /**
     * symbol → ring 的稳定分配。不能用 String.hashCode 取模：BTC-USDT / ETH-USDT
     * 都落在 ring 2，会把并行撮合退化成单线程。按 symbol 首次出现顺序 round-robin。
     */
    private final ConcurrentHashMap<String, Integer> ringBySymbol = new ConcurrentHashMap<>();
    private final AtomicInteger nextRing = new AtomicInteger();

    /** 连续完成序列器：handler 乱序完成时只推进连续前缀。 */
    private final Object ackMonitor = new Object();
    private final TreeSet<Long> applied = new TreeSet<>();
    private long nextApplied;
    private long lastDispatched;
    private boolean initialized;

    private volatile boolean running;
    private volatile boolean failed;

    @SuppressWarnings("unchecked")
    public OrderFreezeAckDispatcher(
            OrderOperationService operationService,
            ModuleCommitPipeline commitPipeline,
            QueueBacklogStats queues,
            OrderSeqWatermarks seqWatermarks,
            FatalState fatalState) {
        this.operationService = operationService;
        this.commitPipeline = commitPipeline;
        this.queues = queues;
        this.seqWatermarks = seqWatermarks;
        this.fatalState = fatalState;
        this.disruptors = new Disruptor[RING_COUNT];
        this.rings = new RingBuffer[RING_COUNT];
        for (int index = 0; index < RING_COUNT; index++) {
            int ringIndex = index;
            Disruptor<AckEvent> disruptor = new Disruptor<>(
                    AckEvent::new,
                    RING_SIZE,
                    runnable -> {
                        Thread thread = new Thread(runnable, "order-ack-match-" + ringIndex);
                        thread.setDaemon(true);
                        return thread;
                    },
                    ProducerType.SINGLE,
                    new BlockingWaitStrategy());
            disruptor.handleEventsWith((event, sequence, endOfBatch) -> onEvent(event));
            disruptor.setDefaultExceptionHandler(new ExceptionHandler<>() {
                @Override
                public void handleEventException(Throwable ex, long sequence, AckEvent event) {
                    AeronFreezeResultBatch batch = event == null ? null : event.batch();
                    log.error("order ack dispatcher handler failed: linkSeq={}",
                            batch == null ? -1 : batch.linkSeq(), ex);
                    failed = true;
                    fatalState.markFatal("order-ack-dispatcher", ex);
                }

                @Override
                public void handleOnStartException(Throwable ex) {
                    log.error("order ack dispatcher start failed", ex);
                    failed = true;
                }

                @Override
                public void handleOnShutdownException(Throwable ex) {
                    log.error("order ack dispatcher shutdown failed", ex);
                }
            });
            this.disruptors[index] = disruptor;
        }
    }

    public void start() {
        if (running) {
            return;
        }
        for (int index = 0; index < RING_COUNT; index++) {
            rings[index] = disruptors[index].start();
            queues.registerRing(QueueBacklogStats.RING_ORDER_ACK_PREFIX + index, rings[index]);
        }
        running = true;
        log.debug("order freeze ack dispatcher started: rings={}, ringSize={}",
                RING_COUNT, RING_SIZE);
    }

    /**
     * 按到达顺序去重后投入 symbol 对应的 ring；ring 满时阻塞 poller，形成 Aeron 背压。
     */
    public void dispatch(AeronFreezeResultBatch batch) {
        if (!running || failed) {
            throw new IllegalStateException("order freeze ack dispatcher is not running");
        }
        ensureInitialized();
        long linkSeq = batch.linkSeq();
        if (linkSeq <= lastDispatched) {
            log.warn("duplicate aeron freeze ack ignored: linkSeq={}, dispatchedLinkSeq={}",
                    linkSeq, lastDispatched);
            return;
        }
        if (linkSeq > lastDispatched + 1) {
            // 2003 在同一 stream 内按 linkSeq 顺序到达，缺号说明帧已丢失（解码失败 / 损坏）。
            // 继续投递只会让 recvFreezeAckSeq 永久停在缺号前：订单停在 ACCEPTED、资金被锁、
            // 快照永不静止，applied 无界增长。直接 fatal，重启后由队列同步从账户 WAL 回补。
            IllegalStateException gap = new IllegalStateException(
                    "aeron freeze ack linkSeq gap: expected=" + (lastDispatched + 1)
                            + ", actual=" + linkSeq + ", recvFreezeAckSeq="
                            + seqWatermarks.recvFreezeAckSeq());
            failed = true;
            fatalState.markFatal("order-ack-dispatcher", gap);
            throw gap;
        }
        if (seqWatermarks.isReplayedAck(linkSeq)) {
            // WAL 回放已应用、但连续水位尚未越过：队列缺口回补把后缀重发到这里。
            // 只推进分发水位，不再入 ring / 二次撮合；连续水位由 applied 集合统一推进。
            lastDispatched = linkSeq;
            log.debug("replayed aeron freeze ack skipped: linkSeq={}", linkSeq);
            return;
        }
        lastDispatched = linkSeq;

        String symbol = batch.symbol() == null ? "" : batch.symbol();
        int ringIndex = ringBySymbol.computeIfAbsent(symbol,
                ignored -> Math.floorMod(nextRing.getAndIncrement(), RING_COUNT));
        RingBuffer<AckEvent> ring = rings[ringIndex];
        long sequence = ring.next();
        try {
            ring.get(sequence).set(batch);
        } finally {
            ring.publish(sequence);
        }
    }

    private void ensureInitialized() {
        if (initialized) {
            return;
        }
        synchronized (ackMonitor) {
            if (initialized) {
                return;
            }
            nextApplied = seqWatermarks.recvFreezeAckSeq() + 1;
            lastDispatched = nextApplied - 1;
            // 回放已经应用过的后缀回执：放进连续完成集合，缺口回执 live 完成后
            // 水位可一次越过它们；dispatch 侧另用 isReplayedAck 跳过去重投。
            applied.addAll(seqWatermarks.replayedAcks());
            initialized = true;
        }
    }

    private void onEvent(AckEvent event) {
        AeronFreezeResultBatch batch = event.batch();
        try {
            BatchOutput output = BatchOutput.captureAeron(
                    "order-aeron-freeze-ack", commitPipeline);
            operationService.executeFreezeResultsOrdered(batch, output);
            complete(batch.linkSeq());
        } catch (RuntimeException e) {
            log.error("aeron freeze ack batch failed: linkSeq={}", batch.linkSeq(), e);
            failed = true;
            fatalState.markFatal("order-ack-dispatcher", e);
        } finally {
            event.clear();
        }
    }

    /** handler 完成后推进连续接收水位；乱序完成先暂存，等缺口补齐。 */
    private void complete(long linkSeq) {
        synchronized (ackMonitor) {
            applied.add(linkSeq);
            while (applied.remove(nextApplied)) {
                nextApplied++;
            }
            seqWatermarks.observeRecvFreezeAckSeq(nextApplied - 1);
        }
    }

    public boolean isFailed() {
        return failed;
    }

    public void stop() {
        if (!running) {
            return;
        }
        running = false;
        for (Disruptor<AckEvent> disruptor : disruptors) {
            disruptor.shutdown();
        }
        log.debug("order freeze ack dispatcher stopped");
    }

    /** Disruptor 事件：只持有回执引用，handler 处理完清空。 */
    private static final class AckEvent {

        private AeronFreezeResultBatch batch;

        void set(AeronFreezeResultBatch batch) {
            this.batch = batch;
        }

        AeronFreezeResultBatch batch() {
            return batch;
        }

        void clear() {
            batch = null;
        }
    }
}
