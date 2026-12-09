package com.me.kafka;

import com.me.metrics.QueueBacklogStats;
import com.me.seq.protocol.ModuleId;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.LockSupport;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.SmartLifecycle;

/**
 * 单个模块（委托 / 账户）的 FIFO 提交管线。
 *
 * <p>有状态 service（由 runner 调用）在模块锁内完成业务、分配 seq，并把输出消息与
 * 输入 offset 收集成 {@link SendPackage} 入队；本类唯一的 committer 线程按入队顺序
 * 执行 send（与下单入口一致：不显式 flush、不等待 broker ack，由客户端按 linger 攒批），
 * 一次最多合并 {@code maxPackagesPerTransaction} 个包。
 * runner 入队后立即回去 poll 下一批，不等待发送结果。
 *
 * <p>输入 offset 不在这里提交：committer 只记录诊断水位 {@link #publishedOffsets()}，
 * runner 用该水位做诊断性 commitSync；恢复权威是序列号模块 WAL + 快照。
 *
 * <p><b>FIFO</b>：入队由 service 在 accountLock / orderLock 内通过
 * {@link BatchOutput#enqueue()} 触发，因此队列顺序 == seq 分配顺序 == 状态推进顺序；
 * committer 单线程取包，提交顺序与入队顺序一致。
 *
 * <p><b>两段式 offset-seq</b>：{@link SendPackage#markers()} 不随普通记录立即发送；
 * committer 先发普通记录，等本包全部 broker-ack 后按包顺序补发 marker。因此
 * offset-seq 出现在 Kafka 等价于同包业务输出已交付，admin 的
 * {@code tb_offset_seq.op_seq} 才能作为“输出已归档”的可靠游标。
 *
 * <p><b>回放输出（at-least-once）</b>：启动回放期间 committer 照常投递全部回放输出，
 * 不按 {@code tb_offset_seq.op_seq} 丢弃已归档的包；已经归档过的输出会重复投递，
 * 由 QuestDB 下游按主键 / 业务键去重。回放永远不会因归档游标不精确而漏发输出。
 *
 * <p><b>背压</b>：队列有界（默认 32），满时 {@code put()} 阻塞持有模块锁的消费线程
 * （service 在锁内调用 {@link BatchOutput#enqueue()}），不拒绝、不超时；
 * 压力沿 consumer lag → 下单 ingress ring → HTTP 503 向上传导。
 *
 * <p><b>失败语义</b>：{@code producer.send} 同步失败（缓冲区满 / 序列化等）进入全局
 * fatal、丢弃本批和队列中所有未提交包，并停止 committer；异步发送失败（producer 内部
 * 重试已耗尽）同样进入 fatal：该 record 已不可能送达，继续运行只会在归档侧留下静默
 * 缺口。后续 runner / service 看到 fatal 退出，由外部监控重启整个进程。
 *
 * <p><b>flush</b>：快照需要确认「已入队的包全部交给 producer」。{@link #flush(long)}
 * 按包子数等待 {@code committedPackages >= enqueuedPackages(target)}；这里的提交完成
 * 指 record 已进入 producer 缓冲（不等待 broker ack）。committer 失败或停止时立即抛错，
 * 不会让快照在未提交状态上继续。
 */
public final class ModuleCommitPipeline implements SmartLifecycle {

    private static final Logger log = LoggerFactory.getLogger(ModuleCommitPipeline.class);

    /** 队列空闲时的 poll 等待；用于周期性复查 running / 中断。 */
    private static final long DEQUEUE_WAIT_NANOS = TimeUnit.MILLISECONDS.toNanos(100);

    /** gate 等待链路序号持久化的总超时；超时进入 fatal。 */
    private static final long DURABLE_TIMEOUT_MS = 60_000;

    /** 水位未覆盖目标序号时的重试间隔。 */
    private static final long DURABLE_RETRY_PARK_NANOS = TimeUnit.MILLISECONDS.toNanos(20);

    private final String name;
    private final KafkaClientFactory clientFactory;
    private final FatalState fatalState;
    /** 在数据载体之外执行 gate 的持久化等待；committer 线程独占使用。 */
    private final DurabilityGateService gateService;
    private final QueueBacklogStats queues;
    private final ArrayBlockingQueue<SendPackage> queue;
    private final int pendingLimit;
    /** 已出队、等待提交的包数；只由 committer 线程修改。 */
    private final AtomicInteger pendingDepth = new AtomicInteger();
    private final int maxPackagesPerTransaction;
    private final ConcurrentHashMap<TopicPartition, Long> sentOffsets = new ConcurrentHashMap<>();
    /** (module, linkType) → 最近一次查到的持久化水位；水位单调，只由 committer 线程读写。 */
    private final Map<WatermarkKey, Long> durableLinkSeqCache = new HashMap<>();
    private final AtomicBoolean running = new AtomicBoolean();

    /**
     * flush 等待条件：入队 / 提交的包子数，以及 committer 是否已经停止。
     *
     * <p>包在 {@link #enqueue} 里、真正放入队列之前先计数；提交成功后在 committer
     * 线程里累加已提交数。这样 {@link #flush(long)} 不会把「已经进入队列但还没被
     * committer 看到」的包漏掉。
     */
    private final Object flushMonitor = new Object();
    private long enqueuedPackages;
    private long committedPackages;
    private boolean committerStalled;
    /**
     * 等本包普通记录全部 broker-ack 后才发送的 offset-seq 标记，按包的提交顺序排列。
     *
     * <p>只有 committer 线程发送 / 移除；producer 回调只更新每个元素的完成计数。
     */
    private final ConcurrentLinkedQueue<PendingMarkers> markerQueue = new ConcurrentLinkedQueue<>();

    private volatile KafkaProducer<String, Object> producer;
    private volatile Thread committerThread;

    public ModuleCommitPipeline(String name,
                                KafkaClientFactory clientFactory,
                                FatalState fatalState,
                                int queueCapacity,
                                int maxPackagesPerTransaction,
                                DurabilityGateService gateService,
                                QueueBacklogStats queues) {
        if (queueCapacity <= 0) {
            throw new IllegalArgumentException("queue capacity must be positive: " + queueCapacity);
        }
        if (maxPackagesPerTransaction <= 0) {
            throw new IllegalArgumentException(
                    "max packages per transaction must be positive: " + maxPackagesPerTransaction);
        }
        this.name = name;
        this.clientFactory = clientFactory;
        this.fatalState = fatalState;
        this.gateService = gateService;
        this.queues = queues;
        // 非公平锁：入队顺序由 service 的模块锁串行保证，与锁的公平性无关；公平锁在
        // CPU 超卖时会把「消费者被调度走」放大成生产者排队的 convoy（实测 queue 深度
        // 仅 6/1024 却出现 147 次 >100µs 的 put 等待），因此这里使用默认非公平锁。
        this.queue = new ArrayBlockingQueue<>(queueCapacity);
        if (queues != null) {
            queues.registerFifo(name, this.queue);
        }
        this.pendingLimit = queueCapacity;
        this.maxPackagesPerTransaction = maxPackagesPerTransaction;
    }

    /**
     * 入队；队列满时阻塞，不拒绝、不超时。
     *
     * <p>由 {@link BatchOutput#enqueue()} 在 service 的 accountLock / orderLock 内调用。
     * committer 已停止或引擎 fatal 时直接抛错，避免把包放进一个不会再被消费的队列。
     *
     * <p>回放包也照常入队（at-least-once）：不按 {@code tb_offset_seq} 丢弃已归档输出，
     * 重复行由下游按主键/业务键去重。
     */
    public void enqueue(SendPackage pkg) throws InterruptedException {
        if (!running.get() || fatalState.isFatal()) {
            throw new IllegalStateException("[" + name + "] committer is not running");
        }
        // 先计数再 put：flush 的目标包数必须覆盖已经决定入队的包，
        // 否则 flush 可能在 put 完成前看到 queue 为空而提前返回。
        synchronized (flushMonitor) {
            enqueuedPackages++;
        }
        try {
            queue.put(pkg);
        } catch (InterruptedException e) {
            synchronized (flushMonitor) {
                enqueuedPackages--;
                // 该包没有入队；调用方会进入 fatal，flush 不应继续等待一个不存在的包。
                committerStalled = true;
                flushMonitor.notifyAll();
            }
            throw e;
        }
    }

    /**
     * 等待调用时已经入队的包全部提交完成。
     *
     * <p>只等待 {@code target = 调用瞬间的 enqueuedPackages}；调用之后新入队的包不在
     * 本次等待范围内。快照在持有模块锁、不会再有新包入队时调用，因此最终一次 flush
     * 就是完整的静止点。
     *
     * @throws IllegalStateException committer 已停止 / fatal / 超时 / 中断
     */
    public void flush(long timeoutMillis) {
        long target;
        synchronized (flushMonitor) {
            target = enqueuedPackages;
        }
        long deadline = System.nanoTime()
                + TimeUnit.MILLISECONDS.toNanos(Math.max(1L, timeoutMillis));
        synchronized (flushMonitor) {
            while (committedPackages < target) {
                if (committerStalled) {
                    throw new IllegalStateException(
                            "[" + name + "] committer stopped before flush completed");
                }
                if (fatalState.isFatal()) {
                    throw new IllegalStateException(
                            "[" + name + "] engine is fatal; flush aborted");
                }
                if (!running.get()) {
                    throw new IllegalStateException(
                            "[" + name + "] committer is not running; flush aborted");
                }
                long remainingNanos = deadline - System.nanoTime();
                if (remainingNanos <= 0) {
                    throw new IllegalStateException("[" + name + "] flush timed out: enqueued="
                            + enqueuedPackages + ", committed=" + committedPackages);
                }
                try {
                    flushMonitor.wait(Math.max(1L,
                            TimeUnit.NANOSECONDS.toMillis(remainingNanos)));
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new IllegalStateException("[" + name + "] flush interrupted", e);
                }
            }
        }
    }

    /** P5 诊断水位：record 已交给 producer 的位置；只做诊断，不是恢复权威。 */
    public Map<TopicPartition, Long> publishedOffsets() {
        return Map.copyOf(sentOffsets);
    }

    /** 已入队但尚未提交完成的包子数；用于快照等待日志。 */
    public long inFlightPackages() {
        synchronized (flushMonitor) {
            return enqueuedPackages - committedPackages;
        }
    }

    @Override
    public void start() {
        if (!running.compareAndSet(false, true)) {
            return;
        }
        synchronized (flushMonitor) {
            enqueuedPackages = 0;
            committedPackages = 0;
            committerStalled = false;
        }
        markerQueue.clear();
        // 重启时序列号模块可能换了实现 / 恢复了更早的快照，缓存不能跨进程生命周期复用。
        durableLinkSeqCache.clear();
        // 与 REST 下单入口同款 linger / batch.size，但使用独立的 committer 缓冲区
        // （默认 256MiB）：撮合输出是持续高速流，32MiB 默认缓冲在 broker 停顿约 1s
        // 后就会耗尽，send 抛 BufferExhaustedException 会丢掉整个批次。
        producer = clientFactory.createCommitProducer(name, 0);
        Thread thread = new Thread(this::commitLoop, name + "-thread");
        thread.setDaemon(true);
        committerThread = thread;
        thread.start();
    }

    private void commitLoop() {
        List<SendPackage> pending = new ArrayList<>();
        while (running.get() && !Thread.currentThread().isInterrupted()) {
            try {
                // 普通记录 ack 完成的包，按提交顺序补发 offset-seq 标记。
                drainReadyMarkers();
                if (!drainQueue(pending)) {
                    continue;
                }
                while (!pending.isEmpty() && running.get()
                        && !Thread.currentThread().isInterrupted()) {
                    commitHead(pending, Math.min(pending.size(), maxPackagesPerTransaction));
                    drainReadyMarkers();
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                break;
            } catch (RuntimeException e) {
                fatalState.markFatal(name, e);
                running.set(false);
                break;
            }
        }
        clearPending();
    }

    /**
     * 把队列里已有的包取到 pending（最多 {@code pendingLimit} 个）。
     *
     * @return false 表示等待 {@link #DEQUEUE_WAIT_NANOS} 后队列仍为空
     */
    private boolean drainQueue(List<SendPackage> pending) throws InterruptedException {
        SendPackage first = queue.poll(DEQUEUE_WAIT_NANOS, TimeUnit.NANOSECONDS);
        if (first == null) {
            return false;
        }
        List<SendPackage> taken = new ArrayList<>();
        taken.add(first);
        queue.drainTo(taken, pendingLimit - 1);
        pending.addAll(taken);
        pendingDepth.addAndGet(taken.size());
        return true;
    }

    private void commitHead(List<SendPackage> pending, int count) {
        List<SendPackage> batch = new ArrayList<>(pending.subList(0, count));
        pending.subList(0, count).clear();
        pendingDepth.addAndGet(-count);
        commit(batch);
    }

    /**
     * 等待 gate 要求的链路序号持久化：先比较本地缓存，未覆盖时查询水位并更新缓存，
     * 仍不覆盖则在总超时内重试。
     *
     * <p>水位单调（随序列号模块写入页缓存前进），缓存可以跨批复用：缓存值已覆盖
     * linkSeq 时直接返回，不再发 Aeron 查询。查询失败返回 0，只参与本次比较，
     * 不会让缓存回退。
     */
    void awaitDurable(DurabilityGate gate) {
        if (gate == null) {
            return;
        }
        WatermarkKey key = new WatermarkKey(gate.module(), gate.linkType());
        Long cached = durableLinkSeqCache.get(key);
        if (cached != null && cached >= gate.linkSeq()) {
            return;
        }
        long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(DURABLE_TIMEOUT_MS);
        while (true) {
            long durableLinkSeq = gateService.await(key.module(), key.linkType());
            if (cached == null || durableLinkSeq > cached) {
                durableLinkSeqCache.put(key, durableLinkSeq);
                cached = durableLinkSeq;
            }
            if (cached >= gate.linkSeq()) {
                return;
            }
            if (System.nanoTime() >= deadline) {
                throw new IllegalStateException(
                        "sequence module did not persist link before timeout: module="
                                + gate.module() + ", linkType=" + gate.linkType()
                                + ", linkSeq=" + gate.linkSeq());
            }
            LockSupport.parkNanos(DURABLE_RETRY_PARK_NANOS);
        }
    }

    private void commit(List<SendPackage> batch) {
        // send + 检查 future；输入 offset 由 runner 诊断提交。
        try {
            for (SendPackage pkg : batch) {
                // 持久化 gate 在 committer 线程、真正 send 之前执行；业务线程
                // 已经释放模块锁，避免把 seq fsync 等待带进 accountLock / orderLock。
                awaitDurable(pkg.gate());
                // 先登记标记，再发普通记录：回调可能在 send 返回前完成。
                PendingMarkers markers = registerMarkers(pkg);
                for (ProducerRecord<String, Object> record : pkg.records()) {
                    // 与下单入口一致：只把 record 放入 producer 缓冲，不等待 broker ack。
                    // 异步失败时 producer 内部重试已耗尽，record 不可能再送达；继续运行
                    // 只会在归档侧留下静默缺口，因此置全局 fatal（正常停机时的回调不置位）。
                    producer.send(record, (metadata, error) -> {
                        if (error != null) {
                            log.error("[{}] kafka send failed: topic={}, key={}, source={}",
                                    name, record.topic(), record.key(), pkg.source(), error);
                            if (running.get()) {
                                fatalState.markFatal(name, error);
                            }
                            if (markers != null) {
                                markers.fail();
                            }
                        } else if (markers != null) {
                            markers.ackOne();
                        }
                    });
                }
            }
            recordSentOffsets(batch);
            synchronized (flushMonitor) {
                committedPackages += batch.size();
                flushMonitor.notifyAll();
            }
        } catch (RuntimeException e) {
            fatalState.markFatal(name, e);
            clearPending();
            running.set(false);
        }
    }

    /** 包内有 offset-seq 标记时登记，等普通记录全部 ack 后由 committer 发送。 */
    private PendingMarkers registerMarkers(SendPackage pkg) {
        if (pkg.markers().isEmpty()) {
            return null;
        }
        PendingMarkers markers = new PendingMarkers(pkg.markers(), pkg.records().size());
        markerQueue.add(markers);
        return markers;
    }

    /**
     * 按包的提交顺序补发已就绪的 offset-seq 标记；队首未 ack 时不越过它。
     *
     * <p>这样 offset-seq 记录只会在同包全部业务输出被 broker 确认后出现，admin 侧的
     * {@code tb_offset_seq.op_seq} 才能作为“输出已归档”的可靠游标。
     */
    private void drainReadyMarkers() {
        while (running.get() && !Thread.currentThread().isInterrupted()) {
            if (fatalState.isFatal()) {
                return;
            }
            PendingMarkers head = markerQueue.peek();
            if (head == null || !head.ready()) {
                return;
            }
            markerQueue.poll();
            if (head.failed()) {
                continue;
            }
            try {
                for (ProducerRecord<String, Object> marker : head.markers()) {
                    producer.send(marker, (metadata, error) -> {
                        if (error != null) {
                            log.error("[{}] kafka marker send failed: topic={}, key={}",
                                    name, marker.topic(), marker.key(), error);
                            if (running.get()) {
                                fatalState.markFatal(name, error);
                            }
                        }
                    });
                }
            } catch (RuntimeException e) {
                fatalState.markFatal(name, e);
                running.set(false);
                return;
            }
        }
    }

    private void recordSentOffsets(List<SendPackage> batch) {
        for (SendPackage pkg : batch) {
            for (Map.Entry<TopicPartition, OffsetAndMetadata> entry : pkg.offsets().entrySet()) {
                sentOffsets.merge(entry.getKey(), entry.getValue().offset(), Math::max);
            }
        }
    }

    /** 丢弃队列中未提交的包；runner 不等待提交结果，失败由 fatal + 重启处理。 */
    private void clearPending() {
        List<SendPackage> pending = new ArrayList<>();
        queue.drainTo(pending);
        if (!pending.isEmpty()) {
            log.warn("[{}] dropped {} queued package(s) after committer stop", name, pending.size());
        }
        pendingDepth.set(0);
        markerQueue.clear();
        // 无论正常停机还是失败，都唤醒 flush：未提交的包不会再被提交。
        synchronized (flushMonitor) {
            committerStalled = true;
            flushMonitor.notifyAll();
        }
    }

    @Override
    public void stop() {
        running.set(false);
        Thread thread = committerThread;
        if (thread != null) {
            thread.interrupt();
            try {
                thread.join(Duration.ofSeconds(10).toMillis());
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
        clearPending();
        KafkaProducer<String, Object> currentProducer = producer;
        producer = null;
        if (currentProducer != null) {
            try {
                currentProducer.close(Duration.ofSeconds(5));
            } catch (RuntimeException e) {
                log.warn("[{}] producer close failed", name, e);
            }
        }
    }

    @Override
    public boolean isRunning() {
        return running.get();
    }

    @Override
    public int getPhase() {
        // 早于 KafkaConsumerManager(100) 启动、晚于它停止：先停消费者，再停 committer。
        return 50;
    }

    /** 水位缓存 key：一条链路由 (module, linkType) 唯一确定。 */
    private record WatermarkKey(ModuleId module, int linkType) {
    }

    /**
     * 一个包待发送的 offset-seq 标记及其普通记录 ack 进度。
     *
     * <p>{@code remaining} 由 producer 回调递减；归零且无失败时 {@code ready} 置位，
     * committer 按包顺序把标记发给 producer。
     */
    private static final class PendingMarkers {

        private final List<ProducerRecord<String, Object>> markers;
        private final AtomicInteger remaining;
        private volatile boolean ready;
        private volatile boolean failed;

        private PendingMarkers(List<ProducerRecord<String, Object>> markers, int recordCount) {
            this.markers = markers;
            this.remaining = new AtomicInteger(recordCount);
            this.ready = recordCount == 0;
        }

        private void ackOne() {
            if (remaining.decrementAndGet() == 0 && !failed) {
                ready = true;
            }
        }

        private void fail() {
            failed = true;
            // 让 committer 直接跳过，不阻塞后续包的标记。
            ready = true;
        }

        private boolean ready() {
            return ready;
        }

        private boolean failed() {
            return failed;
        }

        private List<ProducerRecord<String, Object>> markers() {
            return markers;
        }
    }
}
