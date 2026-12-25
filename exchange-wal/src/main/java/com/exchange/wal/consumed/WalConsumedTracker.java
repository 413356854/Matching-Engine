package com.exchange.wal.consumed;

import com.exchange.wal.WalBatchRecord;
import com.lmax.disruptor.AlertException;
import com.lmax.disruptor.BlockingWaitStrategy;
import com.lmax.disruptor.RingBuffer;
import com.lmax.disruptor.Sequence;
import com.lmax.disruptor.SequenceBarrier;
import com.lmax.disruptor.Sequencer;
import com.lmax.disruptor.TimeoutException;
import java.lang.System.Logger;
import java.lang.System.Logger.Level;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicLongArray;
import java.util.concurrent.locks.LockSupport;

/**
 * 全局 consumed/applied/distributed 状态与唯一 {@code consumed.commit} 日志的异步写入器。
 *
 * <p>所有 WAL 通道（Order insert/update、Account Slot、settle ack 两条确认通道）只在
 * 同一个全局内存状态对象中保存。调用方在“该事务的所有目标 Slot WAL 已经持久化/接受”后
 * 把更新发布到 tracker 的 Disruptor 即返回，<b>不等待</b> {@code consumed.commit} 写入或
 * force，与 Slot WAL Ring 的“入队成功即接受”语义一致。唯一 tracker 线程取走已发布事件，
 * 按入队顺序更新内存状态（cells/applied/distributed/commitSeq）并把最新全量快照
 * <b>立即追加</b>到单文件 {@link WalConsumedCommitLog}（复用 FileChannel，不等待 force），
 * 之后按 {@code wal.force-batch-records}（待提交事件数阈值，当前 8192）或
 * {@code wal.commit-interval-ms}（首条未 force 事件等待时间窗，当前 30ms）触发一次
 * {@code force(false)}，与 WAL writer 的 append / force 分工一致。由此：</p>
 * <ul>
 *   <li>一条全局记录同时覆盖本批事件涉及的全部通道与 Account Slot 边界，不存在跨 Slot
 *       各自提交；</li>
 *   <li>生产者发布成功后即可继续分发/推进；不逐事件同步 force，也不等待 tracker 的完成应答；</li>
 *   <li>{@link #snapshot()}、{@link #lastConsumed}、distributed、{@link #commitSequence()}
 *       读取 tracker 已处理的最新内存状态，不等待 force 完成；刚入队尚未被 tracker 处理的事件
 *       可短暂落后，见 {@link #pendingEvents()} 与 {@link #awaitProcessed(long)}；</li>
 *   <li>恢复时只信 {@code consumed.commit} 的最后一条完整记录，超出其边界的 WAL 尾部属于
 *       未提交数据，由 {@link WalConsumedStartup} 截断。</li>
 * </ul>
 *
 * <p>线程模型：多个 WAL 消费线程可并发发布到同一 Disruptor；唯一 tracker 线程处理事件并
 * 复用同一个 {@link WalConsumedCommitLog.Appender} 的
 * {@link java.nio.channels.FileChannel}。{@link #close()} 必须在所有生产者停止后调用；
 * 它会先排空已入队事件、force 未落盘快照，并在 applied 变化时补写一条全局 commit 记录。</p>
 */
public final class WalConsumedTracker implements AutoCloseable {

    public static final int DEFAULT_RING_CAPACITY = 16_384;
    public static final String THREAD_NAME = "wal-consumed-tracker";
    /** 默认 consumed.commit force 间隔（ms）：首条未 force 快照等待达到该时间触发 force。 */
    public static final long DEFAULT_COMMIT_INTERVAL_MILLIS = 30L;
    /** 默认 force 事件数阈值：写入 consumed.commit 后未 force 的事件数达到该值立即 force。 */
    public static final int DEFAULT_FORCE_BATCH_EVENTS = 8_192;
    /** applied 快照的定时补写周期；没有变化时也会写一条 commitSeq 递增的全量记录。 */
    public static final long APPLIED_SNAPSHOT_INTERVAL_MILLIS = 1_000L;
    /** 兼容旧名。 */
    public static final long LATEST_SNAPSHOT_INTERVAL_MILLIS = APPLIED_SNAPSHOT_INTERVAL_MILLIS;
    private static final String SNAPSHOT_THREAD_NAME = "wal-consumed-applied-snapshot";
    /** 等待时间窗到期或阈值时的最长休眠切片，保证关闭/阈值能在 1ms 内被检查。 */
    private static final long FORCE_WAIT_SLICE_NANOS = 1_000_000L;

    private static final Logger LOG = System.getLogger(WalConsumedTracker.class.getName());

    private final Path walRoot;
    private final int orderSlots;
    private final int accountSlots;
    private final int ringCapacity;
    private final long commitIntervalNanos;
    private final int forceBatchEvents;
    /** 与 consumed 进度同属一份全局状态的 applied 水位；只由本 tracker 持有。 */
    private final WalAppliedWatermarks appliedWatermarks;
    private final AtomicLongArray orderDistributed;
    private final AtomicLongArray accountDistributed;
    private final RingBuffer<CommitEvent> ring;
    private final Sequence consumerSequence = new Sequence(Sequencer.INITIAL_CURSOR_VALUE);
    private final SequenceBarrier barrier;
    private final Thread thread;
    /** 仅在 tracker 线程写；读取方只读 volatile sequence。 */
    private final Map<Channel, ProgressCell> cells = new LinkedHashMap<>();
    private final AtomicLong commitSeq = new AtomicLong();
    private final AtomicLong commitCount = new AtomicLong();
    private final AtomicLong snapshotCount = new AtomicLong();
    private final AtomicLong processedEvents = new AtomicLong();
    private final AtomicLong errors = new AtomicLong();
    private volatile WalConsumedCommit lastCommit;
    private volatile ScheduledExecutorService snapshotScheduler;
    private volatile boolean running = true;
    private volatile boolean started;
    private volatile boolean closed;
    /** 复用单个 FileChannel 的 consumed.commit 追加器；append/force/close 串行执行。 */
    private WalConsumedCommitLog.Appender appender;

    public WalConsumedTracker(Path walRoot, int orderSlots, int accountSlots) {
        this(walRoot, orderSlots, accountSlots, DEFAULT_RING_CAPACITY,
                List.of());
    }

    public WalConsumedTracker(Path walRoot, int orderSlots, int accountSlots, int ringCapacity) {
        this(walRoot, orderSlots, accountSlots, ringCapacity,
                List.of());
    }

    public WalConsumedTracker(
            Path walRoot,
            int orderSlots,
            int accountSlots,
            int ringCapacity,
            List<WalConsumedProgress> initialProgress) {
        this(walRoot, orderSlots, accountSlots, ringCapacity, initialProgress,
                DEFAULT_COMMIT_INTERVAL_MILLIS, DEFAULT_FORCE_BATCH_EVENTS);
    }

    public WalConsumedTracker(
            Path walRoot,
            int orderSlots,
            int accountSlots,
            int ringCapacity,
            List<WalConsumedProgress> initialProgress,
            long commitIntervalMillis,
            int forceBatchEvents) {
        if (walRoot == null) {
            throw new IllegalArgumentException("walRoot must not be null");
        }
        if (orderSlots < 0 || accountSlots < 0) {
            throw new IllegalArgumentException(
                    "slot counts must be >= 0: order=" + orderSlots
                            + " account=" + accountSlots);
        }
        if (ringCapacity < 2 || (ringCapacity & (ringCapacity - 1)) != 0) {
            throw new IllegalArgumentException(
                    "ringCapacity must be a power of 2 and >= 2: " + ringCapacity);
        }
        if (initialProgress == null) {
            throw new IllegalArgumentException("initialProgress must not be null");
        }
        if (commitIntervalMillis < 0L) {
            throw new IllegalArgumentException(
                    "commitIntervalMillis must be >= 0: " + commitIntervalMillis);
        }
        if (forceBatchEvents < 1) {
            throw new IllegalArgumentException(
                    "forceBatchEvents must be >= 1: " + forceBatchEvents);
        }
        this.walRoot = walRoot;
        this.orderSlots = orderSlots;
        this.accountSlots = accountSlots;
        this.ringCapacity = ringCapacity;
        this.commitIntervalNanos = Math.max(0L, commitIntervalMillis) * 1_000_000L;
        this.forceBatchEvents = forceBatchEvents;
        this.appliedWatermarks = new WalAppliedWatermarks(orderSlots, accountSlots);
        this.orderDistributed = new AtomicLongArray(orderSlots);
        this.accountDistributed = new AtomicLongArray(accountSlots);
        for (int slot = 0; slot < orderSlots; slot++) {
            register(new Channel(slot, WalConsumedMsgType.ORDER_INSERT));
            register(new Channel(slot, WalConsumedMsgType.ORDER_UPDATE));
            register(new Channel(slot, WalConsumedMsgType.ORDER_CANCEL));
            register(new Channel(slot, WalConsumedMsgType.ORDER_FREEZE_ACK));
        }
        for (int slot = 0; slot < accountSlots; slot++) {
            register(new Channel(slot, WalConsumedMsgType.ACCOUNT));
        }
        WalConsumedCommit persisted = WalConsumedCommitLog.loadLastAndRepair(walRoot);
        if (persisted != null) {
            applyPersisted(persisted);
        } else {
            for (WalConsumedProgress item : initialProgress) {
                if (item == null) {
                    continue;
                }
                ProgressCell cell = cells.get(new Channel(item.slotSource(), item.msgType()));
                if (cell == null) {
                    throw new IllegalArgumentException(
                            "untracked initial WAL consumed channel: slotSource="
                                    + item.slotSource() + " msgType=" + item.msgType());
                }
                cell.sequence = Math.max(cell.sequence, item.sequence());
            }
        }
        this.ring = RingBuffer.createMultiProducer(
                CommitEvent::new, ringCapacity, new BlockingWaitStrategy());
        this.ring.addGatingSequences(consumerSequence);
        this.barrier = ring.newBarrier();
        this.thread = new Thread(this::runLoop, THREAD_NAME);
        this.thread.setDaemon(true);
    }

    private void register(Channel channel) {
        cells.put(channel, new ProgressCell());
    }

    private void applyPersisted(WalConsumedCommit commit) {
        for (WalConsumedProgress item : commit.progress()) {
            ProgressCell cell = cells.get(new Channel(item.slotSource(), item.msgType()));
            if (cell == null) {
                throw new IllegalArgumentException(
                        "persisted consumed commit has untracked channel: slotSource="
                                + item.slotSource() + " msgType=" + item.msgType());
            }
            cell.sequence = item.sequence();
        }
        this.commitSeq.set(commit.commitSeq());
        this.lastCommit = commit;
        this.commitCount.set(1L);
        if (commit.accountApplied().size() != accountSlots) {
            throw new IllegalArgumentException(
                    "persisted account applied count mismatch: committed="
                            + commit.accountApplied().size() + " configured=" + accountSlots);
        }
        for (int slot = 0; slot < accountSlots; slot++) {
            appliedWatermarks.restore(slot, commit.accountApplied().get(slot));
        }
        if (!commit.orderDistributed().isEmpty()) {
            if (commit.orderDistributed().size() != orderSlots) {
                throw new IllegalArgumentException(
                        "persisted order distributed count mismatch: committed="
                                + commit.orderDistributed().size()
                                + " configured=" + orderSlots);
            }
            for (int slot = 0; slot < orderSlots; slot++) {
                orderDistributed.set(slot, commit.orderDistributed().get(slot));
            }
        }
        if (!commit.accountDistributed().isEmpty()) {
            if (commit.accountDistributed().size() != accountSlots) {
                throw new IllegalArgumentException(
                        "persisted account distributed count mismatch: committed="
                                + commit.accountDistributed().size()
                                + " configured=" + accountSlots);
            }
            for (int slot = 0; slot < accountSlots; slot++) {
                accountDistributed.set(slot, commit.accountDistributed().get(slot));
            }
        }
    }

    /** 启动唯一 tracker 线程；全局日志不存在时先写入一条空基线（commitSeq=1）。 */
    public void start() {
        if (closed) {
            throw new IllegalStateException("WAL consumed tracker is closed");
        }
        if (started) {
            throw new IllegalStateException("WAL consumed tracker already started");
        }
        if (lastCommit == null) {
            try {
                WalConsumedCommit baseline = currentState(1L);
                appendCommit(baseline);
                forceCommit();
                lastCommit = baseline;
                commitSeq.set(1L);
                commitCount.set(1L);
            } catch (RuntimeException e) {
                errors.incrementAndGet();
                throw e;
            }
        }
        started = true;
        thread.start();
        ScheduledExecutorService scheduler = Executors.newSingleThreadScheduledExecutor(
                runnable -> {
                    Thread snapshotThread = new Thread(runnable, SNAPSHOT_THREAD_NAME);
                    snapshotThread.setDaemon(true);
                    return snapshotThread;
                });
        this.snapshotScheduler = scheduler;
        scheduler.scheduleAtFixedRate(
                this::requestScheduledSnapshot,
                APPLIED_SNAPSHOT_INTERVAL_MILLIS,
                APPLIED_SNAPSHOT_INTERVAL_MILLIS,
                TimeUnit.MILLISECONDS);
    }

    /**
     * 发布一组通道进度到全局 tracker。成功发布到 Disruptor 即返回，不等待全量快照写入或
     * force；后续由唯一的 {@code wal-consumed-tracker} 线程按入队顺序批量处理。
     */
    public void commitProgress(List<WalConsumedProgress> updates) {
        if (updates == null) {
            throw new IllegalArgumentException("updates must not be null");
        }
        ensureOpenAndStarted();
        for (WalConsumedProgress update : updates) {
            if (update == null) {
                throw new IllegalArgumentException("update must not be null");
            }
            if (update.sequence() <= 0L) {
                throw new IllegalArgumentException(
                        "commit sequence must be > 0: " + update.sequence());
            }
            if (!cells.containsKey(new Channel(update.slotSource(), update.msgType()))) {
                throw new IllegalArgumentException(
                        "untracked WAL consumed channel: slotSource=" + update.slotSource()
                                + " msgType=" + update.msgType());
            }
        }
        enqueue(List.copyOf(updates), List.of());
    }

    public void commitProgress(WalBatchRecord batch) {
        if (batch == null) {
            throw new IllegalArgumentException("batch must not be null");
        }
        commitProgress(List.of(new WalConsumedProgress(
                batch.slotSource(),
                WalConsumedMsgType.fromBatchTypeSource(batch.typeSource()),
                batch.sequence())));
    }

    public void commitProgress(
            int slotSource, WalBatchRecord.TypeSource msgType, long sequence) {
        commitProgress(List.of(new WalConsumedProgress(
                slotSource, WalConsumedMsgType.fromBatchTypeSource(msgType), sequence)));
    }

    public void commitProgress(
            int slotSource, WalConsumedMsgType msgType, long sequence) {
        commitProgress(List.of(new WalConsumedProgress(slotSource, msgType, sequence)));
    }

    /** 在成功把 Order Slot 批次 offer 给下游后，把已分发最高批次号发布到 tracker 队列。 */
    public void recordOrderDistributed(int slot, long sequence) {
        if (slot < 0 || slot >= orderSlots) {
            throw new IllegalArgumentException(
                    "order distributed slot out of range: " + slot);
        }
        if (sequence <= 0L) {
            throw new IllegalArgumentException(
                    "distributed sequence must be > 0: " + sequence);
        }
        ensureOpenAndStarted();
        enqueue(List.of(), List.of(new DistributedUpdate(true, slot, sequence)));
    }

    /** Account Slot 批次成功分发后把该 Slot 的 distributed 发布到 tracker 队列。 */
    public void recordAccountDistributed(int slot, long sequence) {
        if (slot < 0 || slot >= accountSlots) {
            throw new IllegalArgumentException(
                    "account distributed slot out of range: " + slot);
        }
        if (sequence <= 0L) {
            throw new IllegalArgumentException(
                    "distributed sequence must be > 0: " + sequence);
        }
        ensureOpenAndStarted();
        enqueue(List.of(), List.of(new DistributedUpdate(false, slot, sequence)));
    }

    private void ensureOpenAndStarted() {
        if (closed) {
            throw new IllegalStateException("WAL consumed tracker is closed");
        }
        if (!started) {
            throw new IllegalStateException("WAL consumed tracker is not started");
        }
    }

    /** 只做 Disruptor 发布，不创建等待应答，也不触碰磁盘。 */
    private void enqueue(
            List<WalConsumedProgress> updates,
            List<DistributedUpdate> distributedUpdates) {
        long ringSequence = ring.next();
        CommitEvent event = ring.get(ringSequence);
        event.updates = updates;
        event.distributedUpdates = distributedUpdates;
        ring.publish(ringSequence);
    }

    private void requestScheduledSnapshot() {
        if (closed || !started) {
            return;
        }
        try {
            commitProgress(List.of());
        } catch (RuntimeException e) {
            if (!closed) {
                errors.incrementAndGet();
                LOG.log(Level.ERROR, "WAL consumed applied snapshot failed", e);
            }
        }
    }

    private void runLoop() {
        long nextSequence = consumerSequence.get() + 1L;
        long firstUnforcedNanos = 0L;
        long unforcedEvents = 0L;
        while (true) {
            // 多生产者 Sequencer 的 cursor 可能包含已 claim 但尚未 publish 的槽位，
            // 必须经 SequenceBarrier.waitFor 取得连续已发布序号后才能读取事件。
            if (ring.getCursor() < nextSequence) {
                if (!running) {
                    if (unforcedEvents > 0L) {
                        forcePending();
                    }
                    return;
                }
                if (unforcedEvents > 0L) {
                    long remaining =
                            commitIntervalNanos - (System.nanoTime() - firstUnforcedNanos);
                    if (remaining <= 0L) {
                        forcePending();
                        unforcedEvents = 0L;
                        firstUnforcedNanos = 0L;
                    } else {
                        LockSupport.parkNanos(Math.min(remaining, FORCE_WAIT_SLICE_NANOS));
                    }
                    continue;
                }
            }
            long available;
            try {
                available = barrier.waitFor(nextSequence);
            } catch (AlertException e) {
                barrier.clearAlert();
                continue;
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                running = false;
                if (unforcedEvents > 0L) {
                    forcePending();
                }
                return;
            } catch (TimeoutException e) {
                continue;
            }
            if (available < nextSequence) {
                continue;
            }
            long batchEnd = available;
            long batchEvents = batchEnd - nextSequence + 1L;
            boolean appended = false;
            try {
                appended = applyBatch(nextSequence, batchEnd);
            } catch (Throwable t) {
                errors.incrementAndGet();
                LOG.log(Level.ERROR,
                        "WAL consumed batch commit failed: first=" + nextSequence
                                + " last=" + batchEnd, t);
            } finally {
                consumerSequence.set(batchEnd);
                processedEvents.addAndGet(batchEvents);
            }
            nextSequence = batchEnd + 1L;
            if (appended) {
                if (unforcedEvents == 0L) {
                    firstUnforcedNanos = System.nanoTime();
                }
                unforcedEvents += batchEvents;
            }
            if (unforcedEvents > 0L && forceDue(firstUnforcedNanos, unforcedEvents)) {
                forcePending();
                unforcedEvents = 0L;
                firstUnforcedNanos = 0L;
            }
        }
    }

    private boolean forceDue(long firstUnforcedNanos, long unforcedEvents) {
        return unforcedEvents >= forceBatchEvents
                || System.nanoTime() - firstUnforcedNanos >= commitIntervalNanos;
    }

    private void forcePending() {
        try {
            forceCommit();
        } catch (RuntimeException e) {
            errors.incrementAndGet();
            LOG.log(Level.ERROR, "WAL consumed commit force failed", e);
        }
    }

    /** 复用同一个 FileChannel；由 tracker 线程/启动基线/关闭收尾串行调用。 */
    private synchronized void appendCommit(WalConsumedCommit commit) {
        if (appender == null) {
            appender = new WalConsumedCommitLog.Appender(walRoot);
        }
        appender.append(commit);
    }

    private synchronized void forceCommit() {
        if (appender != null) {
            appender.force();
        }
    }

    private synchronized void closeAppender() {
        WalConsumedCommitLog.Appender current = appender;
        appender = null;
        if (current == null) {
            return;
        }
        try {
            current.close();
        } catch (RuntimeException e) {
            errors.incrementAndGet();
            LOG.log(Level.ERROR, "WAL consumed commit appender close failed", e);
        }
    }

    /**
     * 只由 tracker 线程调用：把当前已取出的全部事件按入队顺序合并，立即把完整全局快照
     * 写入 consumed.commit（不等待 force），随后发布内存状态。单个事件校验失败只跳过该
     * 事件并累计 errors，不影响同批其它合法事件；写入失败则整批都不更新内存。
     *
     * @return 是否真的追加了一条快照帧（需要计入待 force 事件数）
     */
    private boolean applyBatch(long firstSequence, long lastSequence) {
        Map<Channel, Long> candidate = new LinkedHashMap<>();
        for (Map.Entry<Channel, ProgressCell> entry : cells.entrySet()) {
            candidate.put(entry.getKey(), entry.getValue().sequence);
        }
        long[] orderCandidate = distributedSnapshot(orderDistributed, orderSlots);
        long[] accountCandidate = distributedSnapshot(accountDistributed, accountSlots);
        int acceptedEvents = 0;
        for (long sequence = firstSequence; sequence <= lastSequence; sequence++) {
            CommitEvent event = ring.get(sequence);
            try {
                applyEvent(event, candidate, orderCandidate, accountCandidate);
                acceptedEvents++;
            } catch (RuntimeException e) {
                errors.incrementAndGet();
                LOG.log(Level.ERROR,
                        "WAL consumed commit failed: updates=" + event.updates, e);
            }
        }
        if (acceptedEvents == 0) {
            return false;
        }
        long nextSeq = commitSeq.get() + 1L;
        WalConsumedCommit next =
                buildCommit(nextSeq, candidate, orderCandidate, accountCandidate);
        boolean progressChanged = !sameProgressAndDistributed(lastCommit, next);
        try {
            appendCommit(next);
        } catch (RuntimeException e) {
            errors.incrementAndGet();
            LOG.log(Level.ERROR,
                    "WAL consumed batch append failed: first=" + firstSequence
                            + " last=" + lastSequence + " events=" + acceptedEvents, e);
            return false;
        }
        for (Map.Entry<Channel, Long> entry : candidate.entrySet()) {
            cells.get(entry.getKey()).sequence = entry.getValue();
        }
        restoreDistributed(orderDistributed, orderCandidate);
        restoreDistributed(accountDistributed, accountCandidate);
        commitSeq.set(nextSeq);
        lastCommit = next;
        commitCount.incrementAndGet();
        if (!progressChanged) {
            snapshotCount.incrementAndGet();
        }
        return true;
    }

    /** 对一个事件先整体校验再合并到候选状态，防止留下半事件更新。 */
    private void applyEvent(
            CommitEvent event,
            Map<Channel, Long> progressCandidate,
            long[] orderCandidate,
            long[] accountCandidate) {
        for (WalConsumedProgress update : event.updates) {
            if (update == null) {
                throw new IllegalArgumentException("update must not be null");
            }
            Channel channel = new Channel(update.slotSource(), update.msgType());
            Long committed = progressCandidate.get(channel);
            if (committed == null) {
                throw new IllegalArgumentException(
                        "untracked WAL consumed channel: slotSource=" + update.slotSource()
                                + " msgType=" + update.msgType());
            }
            if (update.sequence() <= committed) {
                throw new IllegalArgumentException(
                        "non-increasing WAL consumed sequence for slotSource="
                                + update.slotSource() + " msgType=" + update.msgType()
                                + ": committed=" + committed
                                + " incoming=" + update.sequence());
            }
        }
        for (DistributedUpdate update : event.distributedUpdates) {
            if (update.sequence() <= 0L) {
                throw new IllegalArgumentException(
                        "distributed sequence must be > 0: " + update.sequence());
            }
            long[] candidate = update.order() ? orderCandidate : accountCandidate;
            int slotCount = update.order() ? orderSlots : accountSlots;
            if (update.slot() < 0 || update.slot() >= slotCount) {
                throw new IllegalArgumentException(
                        "distributed slot out of range: " + update.slot());
            }
            long committed = candidate[update.slot()];
            if (update.sequence() <= committed) {
                throw new IllegalArgumentException(
                        "non-increasing " + (update.order() ? "order" : "account")
                                + " distributed sequence: slot=" + update.slot()
                                + " committed=" + committed
                                + " incoming=" + update.sequence());
            }
        }
        for (WalConsumedProgress update : event.updates) {
            progressCandidate.put(
                    new Channel(update.slotSource(), update.msgType()), update.sequence());
        }
        for (DistributedUpdate update : event.distributedUpdates) {
            long[] candidate = update.order() ? orderCandidate : accountCandidate;
            candidate[update.slot()] = update.sequence();
        }
    }

    private static long[] distributedSnapshot(AtomicLongArray source, int slots) {
        long[] snapshot = new long[slots];
        for (int slot = 0; slot < slots; slot++) {
            snapshot[slot] = source.get(slot);
        }
        return snapshot;
    }

    private static void restoreDistributed(AtomicLongArray target, long[] snapshot) {
        for (int slot = 0; slot < snapshot.length; slot++) {
            target.set(slot, snapshot[slot]);
        }
    }

    /** 基于候选全量状态构造一条不可变全局快照；applied 取调用时 tracker 持有的最新值。 */
    private WalConsumedCommit buildCommit(
            long seq,
            Map<Channel, Long> progressCandidate,
            long[] orderCandidate,
            long[] accountCandidate) {
        List<WalConsumedProgress> progress = new ArrayList<>(progressCandidate.size());
        for (Map.Entry<Channel, Long> entry : progressCandidate.entrySet()) {
            progress.add(new WalConsumedProgress(
                    entry.getKey().slotSource(), entry.getKey().msgType(), entry.getValue()));
        }
        progress.sort(WalConsumedProgress.ORDER);
        List<WalAccountAppliedSnapshot> applied = new ArrayList<>(accountSlots);
        for (int slot = 0; slot < accountSlots; slot++) {
            applied.add(appliedWatermarks.snapshot(slot));
        }
        List<Long> orderDistributedSnapshot = new ArrayList<>(orderSlots);
        for (long value : orderCandidate) {
            orderDistributedSnapshot.add(value);
        }
        List<Long> accountDistributedSnapshot = new ArrayList<>(accountSlots);
        for (long value : accountCandidate) {
            accountDistributedSnapshot.add(value);
        }
        return new WalConsumedCommit(
                seq, progress, applied, orderDistributedSnapshot, accountDistributedSnapshot);
    }

    /** 只读当前内存状态构造快照，用于启动基线与关闭补写。 */
    private WalConsumedCommit currentState(long seq) {
        Map<Channel, Long> progress = new LinkedHashMap<>();
        for (Map.Entry<Channel, ProgressCell> entry : cells.entrySet()) {
            progress.put(entry.getKey(), entry.getValue().sequence);
        }
        return buildCommit(
                seq, progress,
                distributedSnapshot(orderDistributed, orderSlots),
                distributedSnapshot(accountDistributed, accountSlots));
    }

    /** 合并 Account Slot 通过 FARC 上报的 applied 快照；下一次全局提交/定时/关闭补写会持久化。 */
    public void recordFarc(
            int accountSlot,
            long accountAppliedSeq,
            List<WalOrderAppliedProgress> orderApplied) {
        appliedWatermarks.recordFarc(accountSlot, accountAppliedSeq, orderApplied);
    }

    public long accountApplied(int accountSlot) {
        return appliedWatermarks.accountApplied(accountSlot);
    }

    public long maxOrderInsertApplied(int orderSlot) {
        return appliedWatermarks.maxOrderInsertApplied(orderSlot);
    }

    public long maxOrderUpdateApplied(int orderSlot) {
        return appliedWatermarks.maxOrderUpdateApplied(orderSlot);
    }

    /** 只读取得当前 Account Slot 的 applied 快照（用于持久化/诊断）。 */
    public WalAccountAppliedSnapshot appliedSnapshot(int accountSlot) {
        return appliedWatermarks.snapshot(accountSlot);
    }

    /** tracker 已处理并写入 consumed.commit 的 Order Slot 最高已分发批次号。 */
    public long orderDistributed(int slot) {
        if (slot < 0 || slot >= orderSlots) {
            throw new IllegalArgumentException("order slot out of range: " + slot);
        }
        return orderDistributed.get(slot);
    }

    /** tracker 已处理并写入 consumed.commit 的 Account Slot 最高已分发批次号。 */
    public long accountDistributed(int slot) {
        if (slot < 0 || slot >= accountSlots) {
            throw new IllegalArgumentException("account slot out of range: " + slot);
        }
        return accountDistributed.get(slot);
    }

    /**
     * 当前全局已持久化进度快照。所有通道由同一条已写入且 force 的 commit 记录决定；刚发布
     * 到 tracker 队列但尚未被 tracker 处理的事件可能短暂不包含在内。
     */
    public List<WalConsumedProgress> snapshot() {
        WalConsumedCommit committed = lastCommit;
        if (committed != null) {
            return committed.progress();
        }
        List<WalConsumedProgress> result = new ArrayList<>(cells.size());
        for (Map.Entry<Channel, ProgressCell> entry : cells.entrySet()) {
            result.add(new WalConsumedProgress(
                    entry.getKey().slotSource(), entry.getKey().msgType(),
                    entry.getValue().sequence));
        }
        result.sort(WalConsumedProgress.ORDER);
        return List.copyOf(result);
    }

    public long lastConsumed(int slotSource, WalBatchRecord.TypeSource msgType) {
        return lastConsumed(slotSource, WalConsumedMsgType.fromBatchTypeSource(msgType));
    }

    public long lastConsumed(int slotSource, WalConsumedMsgType msgType) {
        if (msgType == null) {
            throw new IllegalArgumentException("msgType must not be null");
        }
        ProgressCell cell = cells.get(new Channel(slotSource, msgType));
        return cell == null ? 0L : cell.sequence;
    }

    /** 最近一条已持久化全局提交的 commitSeq；异步队列未收口时可能暂时落后于入队进度。 */
    public long commitSequence() {
        return commitSeq.get();
    }

    /** 本 tracker 已写入（含启动基线/关闭补写）的全局 commit 记录数；批量合并只计一条。 */
    public long commitCount() {
        return commitCount.get();
    }

    /** 不改变 consumed/distributed 进度的全局快照记录数（用于 applied 补写/心跳）。 */
    public long snapshotCount() {
        return snapshotCount.get();
    }

    public long processedEvents() {
        return processedEvents.get();
    }

    public long errorCount() {
        return errors.get();
    }

    public long pendingEvents() {
        long pending = ring.getCursor() - consumerSequence.get();
        return Math.max(0L, Math.min(pending, ringCapacity));
    }

    public boolean awaitProcessed(long timeoutNanos) {
        if (timeoutNanos < 0L) {
            throw new IllegalArgumentException(
                    "timeoutNanos must be >= 0: " + timeoutNanos);
        }
        long target = ring.getCursor();
        if (consumerSequence.get() >= target) {
            return true;
        }
        long deadline = System.nanoTime() + timeoutNanos;
        while (consumerSequence.get() < target) {
            if (System.nanoTime() >= deadline || Thread.currentThread().isInterrupted()) {
                return false;
            }
            LockSupport.parkNanos(100_000L);
        }
        return true;
    }

    public int ringCapacity() {
        return ringCapacity;
    }

    public Path walRoot() {
        return walRoot;
    }

    @Override
    public void close() {
        if (closed) {
            return;
        }
        closed = true;
        ScheduledExecutorService scheduler = snapshotScheduler;
        snapshotScheduler = null;
        if (scheduler != null) {
            scheduler.shutdownNow();
            boolean interrupted = false;
            try {
                while (!scheduler.awaitTermination(2L, TimeUnit.SECONDS)) {
                    // consumer 仍运行，scheduler 被中断不会阻塞 close。
                }
            } catch (InterruptedException e) {
                interrupted = true;
            }
            if (interrupted) {
                Thread.currentThread().interrupt();
            }
        }
        running = false;
        barrier.alert();
        if (started && Thread.currentThread() != thread) {
            boolean interrupted = false;
            while (true) {
                try {
                    thread.join();
                    break;
                } catch (InterruptedException e) {
                    interrupted = true;
                }
            }
            if (interrupted) {
                Thread.currentThread().interrupt();
            }
        }
        if (!started) {
            closeAppender();
            return;
        }
        try {
            // FARC/applied 可能在最后一次进度 commit 后变化；关闭时补写最终全局快照。
            WalConsumedCommit next = currentState(commitSeq.get() + 1L);
            WalConsumedCommit previous = lastCommit;
            if (!samePayload(previous, next)) {
                appendCommit(next);
                commitSeq.set(next.commitSeq());
                lastCommit = next;
                commitCount.incrementAndGet();
                snapshotCount.incrementAndGet();
            }
        } catch (RuntimeException e) {
            errors.incrementAndGet();
            LOG.log(Level.ERROR, "WAL consumed final applied snapshot failed on close", e);
        } finally {
            closeAppender();
        }
    }

    private static boolean samePayload(WalConsumedCommit left, WalConsumedCommit right) {
        return left != null
                && left.progress().equals(right.progress())
                && left.accountApplied().equals(right.accountApplied())
                && left.orderDistributed().equals(right.orderDistributed())
                && left.accountDistributed().equals(right.accountDistributed());
    }

    private static boolean sameProgressAndDistributed(
            WalConsumedCommit left, WalConsumedCommit right) {
        return left != null
                && left.progress().equals(right.progress())
                && left.orderDistributed().equals(right.orderDistributed())
                && left.accountDistributed().equals(right.accountDistributed());
    }

    private record Channel(int slotSource, WalConsumedMsgType msgType) {
    }

    private static final class ProgressCell {
        private volatile long sequence;
    }

    private record DistributedUpdate(boolean order, int slot, long sequence) {
    }

    private static final class CommitEvent {
        private List<WalConsumedProgress> updates;
        private List<DistributedUpdate> distributedUpdates;
    }
}
