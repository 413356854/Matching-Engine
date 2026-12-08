package com.me.account.apply;

import com.lmax.disruptor.BlockingWaitStrategy;
import com.lmax.disruptor.RingBuffer;
import com.lmax.disruptor.dsl.Disruptor;
import com.lmax.disruptor.dsl.ProducerType;
import com.me.account.dto.AeronFreezeCommandsBatch;
import com.me.account.dto.AeronSettlementBatch;
import com.me.account.dto.FundsCommand;
import com.me.account.dto.TradeSettlementCommand;
import com.me.account.service.AccountSeqWatermarks;
import com.me.account.service.AccountService;
import com.me.account.sharding.AccountSharding;
import com.me.kafka.BatchOutput;
import com.me.kafka.FatalState;
import com.me.metrics.QueueBacklogStats;
import java.util.List;
import java.util.concurrent.ConcurrentSkipListMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.locks.LockSupport;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.SmartLifecycle;
import org.springframework.stereotype.Component;

/**
 * 账户 freeze / settle 的 8 路 Disruptor 并行 apply。
 *
 * <p><b>分发</b>：调用方（{@code AccountOperationServiceImpl}）在 {@code accountLock} 内
 * 分配 opSeq 后调用 {@link #dispatchFreeze} / {@link #dispatchSettle}。每批按
 * {@code AccountSharding.slot(userId)} 拆成 8 个下标数组，<b>空 slot 也发布空包</b>，
 * 阻塞 publish 到对应 slot 的 ring。publish 完成即返回，不等待 apply。
 *
 * <p><b>完成顺序（对标序列号）</b>：每条链路单独按对标序列号推进——
 * 下一个冻结批次是 {@code batch.linkSeq() == sendFreezeAckSeq.get() + 1}，
 * 下一个清算批次是 {@code batch.linkSeq() == sendSettleAckSeq.get() + 1}。
 * 两个 send 序号分别由 {@link AccountSeqWatermarks} 维护，和对应 recv 链路序号
 * 严格同号（1:1）：处理完 recv N，send 必然推进到 N。epilogue 只把这些期望号的
 * 批次聚合/发出；如果期望号缺失但同链路已有更大的在途号，说明输入链路出现空洞，
 * 直接进入 fatal，不再继续发错号。
 *
 * <p><b>独立 epilogue</b>：第 8 个完成的 slot handler 只标记批次 complete 并
 * {@code unpark} epilogue，不在 handler 线程上做聚合/发 Aeron。epilogue 每轮按
 * sendAckSeq + 1 取下一批：8 个结果齐了就聚合/发出（funds、seq-info、2003 回执）；
 * 冻结有真实回执、优先处理，清算没有真实回执、在冻结无下一批时处理。
 *
 * <p><b>在途上限</b>：dispatch 前直接检查 {@code freezeInFlight + settleInFlight}
 * 两条在途表的总 size，达到 {@code inFlightLimit} 就 park 等 epilogue 移除批次；
 * 两张 map 只由 dispatcher 写入、epilogue 按对标号移除。
 *
 * <p>phase=59：晚于 committer（50）、早于 account poller（60）启动；停止顺序相反。
 */
@Component
public final class AccountApplyPipeline implements SmartLifecycle {

    private static final Logger log = LoggerFactory.getLogger(AccountApplyPipeline.class);

    /** 每批固定 8 个子包（含空包），完成计数依赖这个常量。 */
    private static final int SLOTS = AccountSharding.SLOTS;

    private static final String RING_NAME_PREFIX = "account-slot-ring-";

    /** epilogue 未拿到 next 批次时的轮询间隔。 */
    private static final long EPILOGUE_PARK_NANOS = TimeUnit.MILLISECONDS.toNanos(50);

    /** 没有在途批次时 epilogue 的休眠间隔。 */
    private static final long IDLE_PARK_NANOS = TimeUnit.MILLISECONDS.toNanos(10);

    /** dispatch 等在途名额时的轮询间隔。 */
    private static final long PERMIT_PARK_NANOS = TimeUnit.MICROSECONDS.toNanos(200);

    /** 卡住诊断日志的最小间隔。 */
    private static final long DIAG_INTERVAL_NANOS = TimeUnit.SECONDS.toNanos(2);

    private final AccountApplyProperties properties;
    private final AccountService accountService;
    private final AccountSeqWatermarks seqWatermarks;
    private final FatalState fatalState;
    private final QueueBacklogStats queues;

    /** 输入冻结 linkSeq（2002）→ 在途批次；只由 dispatcher 写入、epilogue 按对标号移除。 */
    private final ConcurrentSkipListMap<Long, AccountBatchContext> freezeInFlight =
            new ConcurrentSkipListMap<>();
    /** 输入清算 linkSeq（2004）→ 在途批次；key 空间与冻结独立。 */
    private final ConcurrentSkipListMap<Long, AccountBatchContext> settleInFlight =
            new ConcurrentSkipListMap<>();
    /** epilogue 卡住诊断：当前等待的两条链路期望号与开始等待时间（只由 epilogue 线程读写）。 */
    private long diagFreezeSeq = Long.MIN_VALUE;
    private long diagSettleSeq = Long.MIN_VALUE;
    private long diagSinceNanos;
    private final Disruptor<SlotEvent>[] disruptors;
    private final RingBuffer<SlotEvent>[] rings;

    private final AtomicBoolean running = new AtomicBoolean();
    private volatile Thread epilogueThread;
    private volatile AccountBatchCompleter completer;

    @SuppressWarnings("unchecked")
    public AccountApplyPipeline(AccountApplyProperties properties,
                                AccountService accountService,
                                AccountSeqWatermarks seqWatermarks,
                                FatalState fatalState,
                                QueueBacklogStats queues) {
        this.properties = properties;
        this.accountService = accountService;
        this.seqWatermarks = seqWatermarks;
        this.fatalState = fatalState;
        this.queues = queues;
        this.disruptors = new Disruptor[SLOTS];
        this.rings = new RingBuffer[SLOTS];
    }

    /** 由 AccountOperationServiceImpl 在 @PostConstruct 注册。 */
    public void setCompleter(AccountBatchCompleter completer) {
        this.completer = completer;
    }

    public boolean enabled() {
        return properties.enabled();
    }

    public long quiesceTimeoutMillis() {
        return properties.quiesceTimeoutMs();
    }

    // ------------------------------------------------------------------
    // 分发
    // ------------------------------------------------------------------

    public void dispatchFreeze(long opSeq, AeronFreezeCommandsBatch batch, BatchOutput output) {
        ensureRunning();
        int[][] indexes = splitFreeze(batch.msgList());
        acquirePermit();
        FreezeBatchContext context = new FreezeBatchContext(batch.linkSeq(), opSeq, batch, output, indexes);
        register(freezeInFlight, context, "freeze");
        publish(context);
    }

    public void dispatchSettle(long opSeq, AeronSettlementBatch batch, BatchOutput output) {
        ensureRunning();
        if (!supportsSettleBatch(batch)) {
            throw new IllegalArgumentException("multi-user settlement batch requires serial apply");
        }
        int[][] indexes = splitSettle(batch.msgList());
        acquirePermit();
        SettleBatchContext context = new SettleBatchContext(batch.linkSeq(), opSeq, batch, output, indexes);
        register(settleInFlight, context, "settle");
        publish(context);
    }

    /**
     * 多用户腿的清算命令不能按 slot 拆分（会破坏多腿原子性），整批回退串行。
     * 当前委托侧已把成交拆成买方/卖方两条单用户命令，正常不会走到 false。
     */
    public static boolean supportsSettleBatch(AeronSettlementBatch batch) {
        if (batch == null) {
            return false;
        }
        for (TradeSettlementCommand command : batch.msgList()) {
            if (command == null) {
                continue;
            }
            List<TradeSettlementCommand.SettlementLeg> legs = command.legs();
            if (legs == null || legs.isEmpty()) {
                return false;
            }
            long userId = legs.get(0).userId();
            for (TradeSettlementCommand.SettlementLeg leg : legs) {
                if (leg.userId() != userId) {
                    return false;
                }
            }
        }
        return true;
    }

    /** 在途上限：直接检查两张在途表的总 size，达到上限就 park 等 epilogue 移除批次。 */
    private void acquirePermit() {
        int limit = properties.inFlightLimit();
        long started = System.nanoTime();
        long lastLogNanos = started;
        while (inFlightCount() >= limit) {
            long now = System.nanoTime();
            if (!running.get()) {
                throw new IllegalStateException("account apply pipeline is stopping");
            }
            if (now - lastLogNanos >= DIAG_INTERVAL_NANOS) {
                lastLogNanos = now;
                log.warn("account dispatch waiting for in-flight slot: inFlight={}, limit={}, "
                                + "freeze={}, settle={}, waitedMs={}, {}",
                        inFlightCount(), limit, freezeInFlight.size(), settleInFlight.size(),
                        (now - started) / 1_000_000L, describeEpilogue());
            }
            LockSupport.parkNanos(PERMIT_PARK_NANOS);
        }
    }

    private void register(ConcurrentSkipListMap<Long, AccountBatchContext> inFlight,
                          AccountBatchContext context, String type) {
        AccountBatchContext previous = inFlight.putIfAbsent(context.linkSeq(), context);
        if (previous != null) {
            throw new IllegalStateException("duplicate account in-flight " + type
                    + " linkSeq: " + context.linkSeq());
        }
    }

    /** 卡住诊断：两条链路各自在等哪个对标号、上下文状态、在途与许可数量。 */
    private String describeEpilogue() {
        return "freezeNext=" + seqWatermarks.sendFreezeAckSeq() + 1
                + describeNext(freezeInFlight, "freeze")
                + ", settleNext=" + (seqWatermarks.sendSettleAckSeq() + 1)
                + describeNext(settleInFlight, "settle")
                + ", inFlightBatches=" + inFlightCount();
    }

    private String describeNext(ConcurrentSkipListMap<Long, AccountBatchContext> inFlight,
                                String type) {
        long expected = "freeze".equals(type)
                ? seqWatermarks.sendFreezeAckSeq() + 1
                : seqWatermarks.sendSettleAckSeq() + 1;
        AccountBatchContext context = inFlight.get(expected);
        String state = context == null
                ? "missing"
                : "opSeq=" + context.opSeq()
                        + ",remaining=" + context.remainingSlots()
                        + ",complete=" + context.isComplete()
                        + ",commands=" + context.commandCount();
        return "[" + state + ", queued=" + inFlight.size()
                + (inFlight.isEmpty() ? "" : ", range=" + inFlight.firstKey()
                        + ".." + inFlight.lastKey()) + "]";
    }

    private void publish(AccountBatchContext context) {
        int published = 0;
        try {
            for (int slot = 0; slot < SLOTS; slot++) {
                RingBuffer<SlotEvent> ring = rings[slot];
                long sequence = ring.next();
                try {
                    ring.get(sequence).set(context, slot);
                } finally {
                    ring.publish(sequence);
                }
                published++;
            }
        } catch (Throwable error) {
            context.fail(error);
            // 已发布的子包由各自 handler 完成；未发布的在这里补齐计数，保证批次能收尾。
            for (int slot = published; slot < SLOTS; slot++) {
                completeSlot(context, slot);
            }
            throw error instanceof RuntimeException runtime
                    ? runtime
                    : new IllegalStateException("account apply dispatch failed", error);
        }
    }

    // ------------------------------------------------------------------
    // handler 完成
    // ------------------------------------------------------------------

    /**
     * slot handler 完成一个子包。第 8 个完成的 handler 只标记 complete 并唤醒
     * epilogue；聚合/发出不在 handler 线程上执行，避免拖慢某个 slot 的 ring。
     */
    void completeSlot(AccountBatchContext context, int slot) {
        if (!context.completeSlot(slot)) {
            return;
        }
        Thread epilogue = epilogueThread;
        if (epilogue != null) {
            LockSupport.unpark(epilogue);
        }
    }

    /**
     * 独立 epilogue：每条链路按对标序列号推进——下一个冻结批次是
     * {@code linkSeq == sendFreezeAckSeq + 1}，下一个清算批次是
     * {@code linkSeq == sendSettleAckSeq + 1}；冻结有真实回执，优先处理。
     * 期望号的批次 8 个结果都齐了才聚合/发出；期望号缺失而同链路已有更大的在途号时
     * 直接 fatal（链路空洞，不能跳号发）；否则 sleep 50ms（完成时会 unpark）。
     *
     * <p>线程退出前必须让失败可见：任何未捕获异常（链路空洞、在途表/号状态异常）都会
     * 置 {@code running=false} 并 {@link FatalState#markFatal}。少了这一步，线程静默死亡后
     * dispatch 仍往 slot ring 里塞批次；在途名额用尽时 poller 持 {@code accountLock}
     * 永久 park，整条主链只能表现为 ingress 503，且没有任何 fatal 可观测。
     */
    private void epilogueLoop() {
        try {
            while (running.get()) {
                if (Thread.currentThread().isInterrupted()) {
                    return;
                }
                long nextFreeze = seqWatermarks.sendFreezeAckSeq() + 1;
                long nextSettle = seqWatermarks.sendSettleAckSeq() + 1;
                AccountBatchContext freeze = null;
                AccountBatchContext settle = null;
                if (!freezeInFlight.isEmpty()) {
                    freeze = freezeInFlight.get(nextFreeze);
                    checkLinkGap(freeze, freezeInFlight, nextFreeze, "freeze");
                    if (!freeze.isComplete()) {
                        freeze = null;
                    }
                }
                if (!settleInFlight.isEmpty()) {
                    settle = settleInFlight.get(nextSettle);
                    checkLinkGap(settle, settleInFlight, nextSettle, "settle");
                    if (!settle.isComplete()) {
                        settle = null;
                    }
                }
                if (freeze == null && settle == null) {
                    // 没有在途批次：epilogue 空闲等 dispatch，10ms 后再看，不空转。
                    diagFreezeSeq = Long.MIN_VALUE;
                    diagSettleSeq = Long.MIN_VALUE;
                    LockSupport.parkNanos(IDLE_PARK_NANOS);
                    continue;
                }
                if (freeze != null && freeze.isComplete()) {
                    completeBatch(freeze);
                    freezeInFlight.remove(freeze.linkSeq());
                }
                if (settle != null && settle.isComplete()) {
                    completeBatch(settle);
                    settleInFlight.remove(settle.linkSeq());
                }
            }
        } catch (Throwable error) {
            // 先停 pipeline：acquirePermit 每 200µs 检查 running，正在等名额的 poller
            // 会抛 IllegalStateException 退出，而不是继续分发到没人聚合的 ring。
            running.set(false);
            fatalState.markFatal("account-epilogue", error);
        }
    }

    /**
     * 取到期望批次后立刻检查：context 为 null 且该链路仍有在途批次，就是链路空洞；
     * 表为空表示该链路还没有任何后续批次，属于正常等待。
     *
     * <p>同一链路的批次由 accountLock 内的 dispatch 按 linkSeq 递增顺序注册，后到的帧
     * 不可能先于缺失号出现，因此等待不能补齐空洞；异常抛到 {@link #epilogueLoop()}
     * 的外层 catch，由它统一进入 fatal。
     */
    private void checkLinkGap(AccountBatchContext context,
                              ConcurrentSkipListMap<Long, AccountBatchContext> inFlight,
                              long expected, String type) {
        if (context == null) {
            throw new IllegalStateException("account " + type
                    + " linkSeq gap: expected=" + expected + ", queued=" + inFlight.size()
                    + ", range=" + inFlight.firstKey() + ".." + inFlight.lastKey());
        }
    }

    private void completeBatch(AccountBatchContext context) {
        try {
            Throwable failure = context.failure();
            if (failure != null) {
                fatalState.markFatal("account-apply", failure);
            } else {
                AccountBatchCompleter current = completer;
                if (current == null) {
                    throw new IllegalStateException("account batch completer is not registered");
                }
                if (context instanceof FreezeBatchContext freeze) {
                    current.completeFreeze(freeze);
                } else {
                    current.completeSettle((SettleBatchContext) context);
                }
            }
        } catch (Throwable error) {
            fatalState.markFatal("account-apply", error);
        }
    }

    // ------------------------------------------------------------------
    // 排空 / 生命周期
    // ------------------------------------------------------------------

    /** 等待所有已分发批次完成（含聚合/发出）；调用方持有 accountLock 时使用。 */
    public boolean awaitInFlightEmpty(long timeoutMillis) {
        if (!properties.enabled()) {
            return true;
        }
        long deadline = System.nanoTime()
                + TimeUnit.MILLISECONDS.toNanos(Math.max(1L, timeoutMillis));
        while (!inFlightEmpty()) {
            if (Thread.currentThread().isInterrupted()) {
                return false;
            }
            if (System.nanoTime() >= deadline) {
                return false;
            }
            LockSupport.parkNanos(1_000_000L);
        }
        return true;
    }

    public boolean inFlightEmpty() {
        return freezeInFlight.isEmpty() && settleInFlight.isEmpty();
    }

    /** 两条链路的在途批次数；仅用于诊断与等待超时报错，size() 非 O(1)。 */
    public int inFlightCount() {
        return freezeInFlight.size() + settleInFlight.size();
    }

    @Override
    public void start() {
        if (!properties.enabled() || !running.compareAndSet(false, true)) {
            return;
        }
        try {
            for (int slot = 0; slot < SLOTS; slot++) {
                final int ringIndex = slot;
                AccountSlotHandler handler = new AccountSlotHandler(
                        ringIndex, this, accountService);
                Disruptor<SlotEvent> disruptor = new Disruptor<>(
                        SlotEvent::new,
                        properties.ringSize(),
                        runnable -> {
                            Thread thread = new Thread(runnable, "account-slot-" + ringIndex);
                            thread.setDaemon(true);
                            return thread;
                        },
                        ProducerType.SINGLE,
                        new BlockingWaitStrategy());
                disruptor.handleEventsWith(handler);
                RingBuffer<SlotEvent> ring = disruptor.start();
                disruptors[slot] = disruptor;
                rings[slot] = ring;
                queues.registerRing(RING_NAME_PREFIX + slot, ring);
            }
            // 在途批次是 slot ring 之外的另一段：批次 register 后到 epilogue 发出前都算在途，
            // slot handler 处理完后 ring 可能已空但批次仍在等 epilogue。单独暴露两张表的 size。
            queues.registerGauge("account-freeze-inflight",
                    () -> (long) freezeInFlight.size(), properties.inFlightLimit());
            queues.registerGauge("account-settle-inflight",
                    () -> (long) settleInFlight.size(), properties.inFlightLimit());
            Thread epilogue = new Thread(this::epilogueLoop, "account-epilogue");
            epilogue.setDaemon(true);
            epilogueThread = epilogue;
            epilogue.start();
        } catch (RuntimeException e) {
            stopDisruptors();
            running.set(false);
            throw e;
        }
    }

    @Override
    public void stop() {
        boolean wasRunning = running.getAndSet(false);
        Thread epilogue = epilogueThread;
        if (epilogue != null) {
            LockSupport.unpark(epilogue);
        }
        if (wasRunning) {
            // poller 已先停（phase 60）；epilogue 继续把在途批次聚合/发完，再关 handler。
            awaitInFlightEmpty(properties.quiesceTimeoutMs());
            if (epilogue != null) {
                try {
                    epilogue.join(TimeUnit.SECONDS.toMillis(5));
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
                if (epilogue.isAlive()) {
                    epilogue.interrupt();
                }
            }
        }
        // fatal 路径已把 running 置 false、epilogue 线程自行退出，这里仍要释放 handler 线程。
        stopDisruptors();
    }

    /** 每个 Disruptor 只 shutdown 一次；halt 之后若仍有 backlog，再次 shutdown 会死等。 */
    private void stopDisruptors() {
        for (int index = 0; index < SLOTS; index++) {
            Disruptor<SlotEvent> disruptor = disruptors[index];
            if (disruptor != null) {
                disruptors[index] = null;
                disruptor.shutdown();
            }
        }
    }

    @Override
    public boolean isRunning() {
        return running.get();
    }

    @Override
    public int getPhase() {
        // committer 50 之后、account poller 60 之前启动；停止顺序相反。
        return 59;
    }

    // ------------------------------------------------------------------
    // 分组
    // ------------------------------------------------------------------

    private static int[][] splitFreeze(List<FundsCommand> commands) {
        int[] counts = new int[SLOTS];
        for (FundsCommand command : commands) {
            counts[command == null ? 0 : AccountSharding.slot(command.userId())]++;
        }
        int[][] indexes = allocate(counts);
        int[] positions = new int[SLOTS];
        for (int index = 0; index < commands.size(); index++) {
            FundsCommand command = commands.get(index);
            int slot = command == null ? 0 : AccountSharding.slot(command.userId());
            indexes[slot][positions[slot]++] = index;
        }
        return indexes;
    }

    private static int[][] splitSettle(List<TradeSettlementCommand> commands) {
        int[] counts = new int[SLOTS];
        for (TradeSettlementCommand command : commands) {
            counts[slotOf(command)]++;
        }
        int[][] indexes = allocate(counts);
        int[] positions = new int[SLOTS];
        for (int index = 0; index < commands.size(); index++) {
            int slot = slotOf(commands.get(index));
            indexes[slot][positions[slot]++] = index;
        }
        return indexes;
    }

    private static int slotOf(TradeSettlementCommand command) {
        if (command == null || command.legs() == null || command.legs().isEmpty()) {
            return 0;
        }
        return AccountSharding.slot(command.legs().get(0).userId());
    }

    private static int[][] allocate(int[] counts) {
        int[][] indexes = new int[SLOTS][];
        for (int slot = 0; slot < SLOTS; slot++) {
            indexes[slot] = new int[counts[slot]];
        }
        return indexes;
    }

    private void ensureRunning() {
        if (!properties.enabled() || !running.get()) {
            throw new IllegalStateException("account apply pipeline is not running");
        }
    }
}
