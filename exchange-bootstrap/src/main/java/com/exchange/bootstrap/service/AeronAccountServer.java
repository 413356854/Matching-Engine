package com.exchange.bootstrap.service;

import com.exchange.account.AccountResult;
import com.exchange.account.FundsFlowSink;
import com.exchange.account.backup.AccountBackupCodec;
import com.exchange.account.partition.AccountEngine;
import com.exchange.account.partition.AccountPartitions;
import com.exchange.bootstrap.config.MarketRegistry;
import com.exchange.common.backup.BackupModule;
import com.exchange.common.backup.BackupRecord;
import com.exchange.common.metrics.FlowTiming;
import com.exchange.common.rpc.AccountCommandCodec;
import com.exchange.common.rpc.FreezeAckBatchRecordCodec;
import com.exchange.common.rpc.OrderIngressCodec;
import com.exchange.common.rpc.OrderSlotBatchCodec;
import com.exchange.common.rpc.SlotWalEnvelope;
import com.exchange.transport.aeron.AeronIdleStrategies;
import com.exchange.transport.aeron.AeronSupport;
import com.exchange.wal.WalBatchRecord;
import com.exchange.wal.restart.WalRestartReplayer;
import io.aeron.Aeron;
import io.aeron.FragmentAssembler;
import io.aeron.Publication;
import io.aeron.Subscription;
import io.aeron.logbuffer.FragmentHandler;
import java.lang.System.Logger;
import java.lang.System.Logger.Level;
import java.time.Instant;
import java.util.List;
import java.util.Locale;
import java.util.function.Consumer;
import java.util.concurrent.atomic.LongAdder;
import java.util.concurrent.locks.LockSupport;
import org.agrona.concurrent.IdleStrategy;
import org.agrona.concurrent.UnsafeBuffer;

/**
 * Account 服务的并行异步入口：每个 Account Slot 一个 Worker 线程（设计文档 §3 / §4.5）。
 *
 * <p>每个 Account Slot i：</p>
 * <ul>
 *   <li>订阅自己的命令队列 {@code 2000+i}（由 WAL 模块写入，消息带
 *       {@link SlotWalEnvelope} 序列号封装；包含 Order Slot Worker 的冻结/解冻/结算命令
 *       与 admin 充值）；</li>
 *   <li>把冻结回执发到 Order Freeze-Ack WAL 队列 {@code 3001}（带 symbolId），由 WAL
 *       模块落盘后按 {@code slot(pairId)} 路由回 Order Slot 队列；下游背压时阻塞重试，
 *       不超时丢弃回执。每处理完一个入站 {@code SlotWalEnvelope} 批次，无论是否产生
 *       FREEZE_ACK 消息，都向同一流返回一条 {@code FreezeAckBatchRecordCodec} 批次记录
 *       （本批批次序列号 + 消费消息数），供 WAL 回补 freeze-ack 水位。结算/解冻以冻结
 *       成功为前提，执行后不再回执，也不占用 Order Submit WAL；</li>
 *   <li>把 admin 充值回执发到自己的 admin 应答流 {@code 2100+i}。</li>
 * </ul>
 *
 * <p>只有冻结和充值需要回执。Account 只维护余额；冻结/解冻/结算命令的币种账户与金额均由 Order
 * 计算，Account 不保存订单信息，也不会跨 Slot 修改别人的账户状态。</p>
 */
public final class AeronAccountServer implements AutoCloseable {

    private static final Logger LOG = System.getLogger(AeronAccountServer.class.getName());

    private final SlotAgent[] agents;
    private final Publication orderFreezeAckWalPublication;
    private final Aeron ownedAeron;
    private final long startedNanos = System.nanoTime();
    private boolean agentsStarted;

    private AeronAccountServer(
            SlotAgent[] agents, Publication orderFreezeAckWalPublication, Aeron ownedAeron) {
        this.agents = agents;
        this.orderFreezeAckWalPublication = orderFreezeAckWalPublication;
        this.ownedAeron = ownedAeron;
    }

    /** 在已有的共享 {@link Aeron} 上创建所有 Account Slot 的 Worker，但尚未启动消费线程。 */
    public static AeronAccountServer create(
            Aeron aeron, AeronSettings settings, AccountPartitions partitions, MarketRegistry market) {
        if (aeron == null) {
            throw new IllegalArgumentException("aeron must not be null");
        }
        if (settings == null) {
            throw new IllegalArgumentException("settings must not be null");
        }
        if (partitions == null) {
            throw new IllegalArgumentException("partitions must not be null");
        }
        if (market == null) {
            throw new IllegalArgumentException("market must not be null");
        }
        int accountSlotCount = settings.accountSlotCount();
        if (partitions.slotCount() != accountSlotCount) {
            throw new IllegalArgumentException("account slot count mismatch: partitions="
                    + partitions.slotCount() + " streams=" + accountSlotCount);
        }
        Publication orderFreezeAckWalPublication = null;
        SlotAgent[] agents = new SlotAgent[accountSlotCount];
        try {
            orderFreezeAckWalPublication = aeron.addPublication(
                    settings.channel(), settings.orderFreezeAckWalStream());
            for (int slot = 0; slot < accountSlotCount; slot++) {
                Subscription subscription = aeron.addSubscription(
                        settings.channel(), settings.accountRequestStream(slot));
                Publication adminAcks = aeron.addPublication(
                        settings.channel(), settings.accountReplyStream(slot));
                agents[slot] = new SlotAgent(
                        slot,
                        subscription,
                        adminAcks,
                        orderFreezeAckWalPublication,
                        partitions.engine(slot),
                        partitions.fundsFlowSink(slot),
                        market,
                        settings.orderSlotCount());
            }
        } catch (RuntimeException e) {
            closeAll(agents);
            closeAll(new Object[] {orderFreezeAckWalPublication});
            throw e;
        }
        AeronAccountServer server =
                new AeronAccountServer(
                        agents, orderFreezeAckWalPublication, null);
        return server;
    }

    /**
     * 创建并立即启动所有 Account Slot 消费线程。生产启动若要在消费者启动前完成 WAL 回放，
     * 使用 {@link #create}，恢复完成后调用 {@link #startAgents()}。
     */
    public static AeronAccountServer start(
            Aeron aeron, AeronSettings settings, AccountPartitions partitions, MarketRegistry market) {
        AeronAccountServer server = create(aeron, settings, partitions, market);
        server.startAgents();
        return server;
    }

    /** 自建 Aeron 的便捷版本（Account 进程独立部署时使用）。 */
    public static AeronAccountServer start(
            AeronSettings settings, AccountPartitions partitions, MarketRegistry market) {
        Aeron aeron = AeronSupport.connect(settings.aeronDir());
        try {
            AeronAccountServer server = start(aeron, settings, partitions, market);
            AeronAccountServer owned = new AeronAccountServer(
                    server.agents, server.orderFreezeAckWalPublication, aeron);
            owned.agentsStarted = true;
            return owned;
        } catch (RuntimeException e) {
            aeron.close();
            throw e;
        }
    }

    public int slotCount() {
        return agents.length;
    }

    /** 启动固定的 Account Slot 消费线程；只允许在启动恢复完成后调用一次。 */
    public synchronized void startAgents() {
        if (agentsStarted) {
            return;
        }
        agentsStarted = true;
        for (SlotAgent agent : agents) {
            agent.start();
        }
    }

    /** 尚未启动消费者时，把指定 Slot 的恢复目标接到生产状态机。 */
    public WalRestartReplayer.Target<AeronReplayOutput> recoveryTarget(int slot) {
        if (slot < 0 || slot >= agents.length) {
            throw new IllegalArgumentException("account slot out of range: " + slot);
        }
        if (agentsStarted) {
            throw new IllegalStateException(
                    "account consumers are already running; recovery must happen before startAgents");
        }
        SlotAgent agent = agents[slot];
        return new WalRestartReplayer.Target<>() {
            @Override
            public void restoreGenesis() {
                agent.restoreGenesis();
            }

            @Override
            public void restoreBackup(BackupRecord record, String backupJson) {
                agent.restoreBackup(record, backupJson);
            }

            @Override
            public void replay(WalBatchRecord batch, Consumer<AeronReplayOutput> outputs) {
                agent.replay(batch, outputs);
            }
        };
    }

    /** 丢弃正式消费者启动前仍在入口 Aeron 订阅里的旧命令。 */
    public void clearIngressQueues() {
        if (agentsStarted) {
            throw new IllegalStateException(
                    "account consumers are already running; cannot clear ingress queues");
        }
        for (SlotAgent agent : agents) {
            agent.clearIngressQueue();
        }
    }

    /** WAL 重启完成后，把回放期间暂存的 Aeron 出站消息写回各自 Publication。 */
    public void flushRecoveredOutputs(List<AeronReplayOutput> outputs) {
        for (AeronReplayOutput output : outputs) {
            if (output.slot() < 0 || output.slot() >= agents.length) {
                throw new IllegalArgumentException(
                        "replay output account slot out of range: " + output.slot());
            }
            agents[output.slot()].offerRecovered(output);
        }
    }

    public int requestStreamId(int slot) {
        return agents[slot].requestStreamId();
    }

    public int adminAckStreamId(int slot) {
        return agents[slot].adminAckStreamId();
    }

    /** 该 Slot 已处理的账户命令数。 */
    public long handledCount(int slot) {
        return agents[slot].handled;
    }

    public long freezeCount(int slot) {
        return agents[slot].freezes;
    }

    public long settleCount(int slot) {
        return agents[slot].settlements;
    }

    public long depositCount(int slot) {
        return agents[slot].deposits;
    }

    public long droppedCount(int slot) {
        return agents[slot].dropped;
    }

    /**
     * 四条主链流程中 Account 两条流程的逐命令处理耗时，并附带 release/deposit 供对账。
     *
     * <p>计时从当前命令 payload 开始解码到完整处理返回：freeze 包含冻结、回执编码与
     * {@code offerAck}（因此包含冻结回执队列背压等待）；settle 在账户结算返回后结束；
     * release/deposit 同理包含各自完整处理。每条命令的计时段先累加到 Account Slot 线程
     * 本地 {@link FlowTiming.Batch}，每轮 poll 结束后一次性刷入跨线程累计值。</p>
     */
    public String flowTimingJson() {
        long elapsedNanos = Math.max(1L, System.nanoTime() - startedNanos);
        StringBuilder flowsJson = new StringBuilder(2048);
        long freezeCount = 0L;
        long freezeTotalNanos = 0L;
        long freezeMaxNanos = 0L;
        long settleCount = 0L;
        long settleTotalNanos = 0L;
        long settleMaxNanos = 0L;
        long releaseCount = 0L;
        long releaseTotalNanos = 0L;
        long releaseMaxNanos = 0L;
        long depositCount = 0L;
        long depositTotalNanos = 0L;
        long depositMaxNanos = 0L;
        int freezeActiveSlots = 0;
        int settleActiveSlots = 0;
        boolean first = true;
        for (int slot = 0; slot < agents.length; slot++) {
            SlotAgent agent = agents[slot];
            FlowTiming.Snapshot freeze = agent.freezeTiming.snapshot();
            FlowTiming.Snapshot settle = agent.settleTiming.snapshot();
            FlowTiming.Snapshot release = agent.releaseTiming.snapshot();
            FlowTiming.Snapshot deposit = agent.depositTiming.snapshot();
            if (!first) {
                flowsJson.append(',');
            }
            first = false;
            appendFlowJson(flowsJson, "account.freeze", slot, freeze);
            flowsJson.append(',');
            appendFlowJson(flowsJson, "account.settle", slot, settle);
            flowsJson.append(',');
            appendFlowJson(flowsJson, "account.release", slot, release);
            flowsJson.append(',');
            appendFlowJson(flowsJson, "account.deposit", slot, deposit);
            if (freeze.count() > 0L) {
                freezeActiveSlots++;
            }
            if (settle.count() > 0L) {
                settleActiveSlots++;
            }
            freezeCount += freeze.count();
            freezeTotalNanos += freeze.totalNanos();
            freezeMaxNanos = Math.max(freezeMaxNanos, freeze.maxNanos());
            settleCount += settle.count();
            settleTotalNanos += settle.totalNanos();
            settleMaxNanos = Math.max(settleMaxNanos, settle.maxNanos());
            releaseCount += release.count();
            releaseTotalNanos += release.totalNanos();
            releaseMaxNanos = Math.max(releaseMaxNanos, release.maxNanos());
            depositCount += deposit.count();
            depositTotalNanos += deposit.totalNanos();
            depositMaxNanos = Math.max(depositMaxNanos, deposit.maxNanos());
        }
        StringBuilder json = new StringBuilder(flowsJson.length() + 1_536);
        json.append("{\"timestamp\":\"").append(Instant.now()).append("\"")
                .append(",\"service\":\"account\"")
                .append(",\"elapsedMs\":").append(millis(elapsedNanos))
                .append(",\"scope\":\"per-command handler wall time: payload decode + complete handler including freeze ack encode/offer; excludes queue poll idle and batch envelope decode; coarse flows cover handler time, threads expose full poll loop busy/idle\"")
                .append(",\"unit\":\"milliseconds\"")
                .append(",\"flows\":[").append(flowsJson).append("]")
                .append(",\"summary\":[");
        appendFlowSummaryJson(json, "account.freeze", freezeCount, freezeTotalNanos, freezeMaxNanos);
        json.append(',');
        appendFlowSummaryJson(json, "account.settle", settleCount, settleTotalNanos, settleMaxNanos);
        json.append(',');
        appendFlowSummaryJson(json, "account.release", releaseCount, releaseTotalNanos, releaseMaxNanos);
        json.append(',');
        appendFlowSummaryJson(json, "account.deposit", depositCount, depositTotalNanos, depositMaxNanos);
        json.append("],\"coarse\":[");
        appendCoarseFlowJson(json, "account.freeze", freezeActiveSlots, freezeCount,
                freezeTotalNanos, freezeMaxNanos, elapsedNanos);
        json.append(',');
        appendCoarseFlowJson(json, "account.settle", settleActiveSlots, settleCount,
                settleTotalNanos, settleMaxNanos, elapsedNanos);
        json.append("],\"threads\":[");
        for (int slot = 0; slot < agents.length; slot++) {
            if (slot > 0) {
                json.append(',');
            }
            appendThreadJson(json, slot, agents[slot], elapsedNanos);
        }
        json.append("]}");
        return json.toString();
    }

    private static void appendCoarseFlowJson(
            StringBuilder json, String flow, int threads, long count,
            long totalNanos, long maxNanos, long elapsedNanos) {
        double elapsedSeconds = elapsedNanos / 1_000_000_000.0;
        double avgUs = count == 0L ? 0.0 : totalNanos / 1_000.0 / count;
        double eventsPerSec = elapsedSeconds <= 0.0 ? 0.0 : count / elapsedSeconds;
        double capacity = threads <= 0 || avgUs <= 0.0
                ? 0.0
                : threads * 1_000_000.0 / avgUs;
        double busyPct = threads <= 0 || elapsedNanos <= 0L
                ? 0.0
                : (double) totalNanos / (double) elapsedNanos / threads;
        json.append("{\"flow\":\"").append(flow).append('"')
                .append(",\"threads\":").append(threads)
                .append(",\"count\":").append(count)
                .append(",\"totalMs\":").append(millis(totalNanos))
                .append(",\"avgUs\":").append(String.format(Locale.ROOT, "%.3f", avgUs))
                .append(",\"maxMs\":").append(millis(maxNanos))
                .append(",\"eventsPerSec\":")
                .append(String.format(Locale.ROOT, "%.3f", eventsPerSec))
                .append(",\"capacityEventsPerSec\":")
                .append(String.format(Locale.ROOT, "%.3f", capacity))
                .append(",\"busyPct\":")
                .append(String.format(Locale.ROOT, "%.4f", busyPct))
                .append('}');
    }

    /** 一个 Account Slot 线程整轮 poll 循环的粗粒度耗时。 */
    private static void appendThreadJson(
            StringBuilder json, int slot, SlotAgent agent, long elapsedNanos) {
        long busyNanos = agent.loopBusyNanos.sum();
        long idleNanos = agent.loopIdleNanos.sum();
        double busyPct = elapsedNanos <= 0L ? 0.0 : (double) busyNanos / elapsedNanos;
        json.append("{\"slot\":").append(slot)
                .append(",\"thread\":\"account-slot-").append(slot).append('"')
                .append(",\"pollCalls\":").append(agent.loopPollCalls.sum())
                .append(",\"pollFragments\":").append(agent.loopPollFragments.sum())
                .append(",\"handled\":").append(agent.handled)
                .append(",\"busyMs\":").append(millis(busyNanos))
                .append(",\"idleMs\":").append(millis(idleNanos))
                .append(",\"busyPct\":").append(String.format(Locale.ROOT, "%.4f", busyPct))
                .append('}');
    }

    private static void appendFlowJson(
            StringBuilder json, String flow, int slot, FlowTiming.Snapshot timing) {
        json.append("{\"flow\":\"").append(flow).append('"')
                .append(",\"slot\":").append(slot)
                .append(",\"count\":").append(timing.count())
                .append(",\"totalMs\":").append(millis(timing.totalNanos()))
                .append(",\"avgUs\":").append(microsAverage(timing.totalNanos(), timing.count()))
                .append(",\"maxMs\":").append(millis(timing.maxNanos()))
                .append('}');
    }

    private static void appendFlowSummaryJson(
            StringBuilder json, String flow, long count, long totalNanos, long maxNanos) {
        json.append("{\"flow\":\"").append(flow).append('"')
                .append(",\"count\":").append(count)
                .append(",\"totalMs\":").append(millis(totalNanos))
                .append(",\"avgUs\":").append(microsAverage(totalNanos, count))
                .append(",\"maxMs\":").append(millis(maxNanos))
                .append('}');
    }

    private static String millis(long nanos) {
        return String.format(Locale.ROOT, "%.6f", nanos / 1_000_000.0);
    }

    private static String microsAverage(long nanos, long count) {
        return count == 0L
                ? "0.000"
                : String.format(Locale.ROOT, "%.3f", nanos / 1_000.0 / count);
    }

    private static void closeAll(Object[] resources) {
        for (Object resource : resources) {
            if (resource == null) {
                continue;
            }
            try {
                if (resource instanceof Subscription subscription) {
                    subscription.close();
                } else if (resource instanceof Publication publication) {
                    publication.close();
                }
            } catch (RuntimeException ignored) {
                // best effort
            }
        }
    }

    @Override
    public void close() {
        for (SlotAgent agent : agents) {
            if (agent != null) {
                agent.close();
            }
        }
        closeAll(new Object[] {orderFreezeAckWalPublication});
        if (ownedAeron != null) {
            ownedAeron.close();
        }
    }

    /** 一个 Account Slot 的 Worker：串行处理本 Slot 账户命令并发布回执。 */
    private static final class SlotAgent implements Runnable {

        private final int slot;
        private final Subscription subscription;
        private final Publication adminAckPublication;
        private final Publication orderFreezeAckWalPublication;
        private final AccountEngine engine;
        private final FundsFlowSink fundsFlowSink;
        /** 创建 Server 时的账户基线（含演示初始余额），作为没有可用备份时的创世状态。 */
        private final List<AccountEngine.AccountState> genesisState;
        /** 创世基线对应的持久化流水序号（演示初始余额充值已推进的 eventSequence）。 */
        private final long genesisEventSequence;
        private final MarketRegistry market;
        private final long[] orderInsertApplied;
        private final long[] orderUpdateApplied;
        private final Thread thread;
        private final UnsafeBuffer sendBuffer = new UnsafeBuffer(new byte[1_024]);
        /** FREEZE_ACK 定长复用缓冲：编码后由 offerAck 同步拷入 sendBuffer（或回放 clone），可反复覆盖。 */
        private final byte[] freezeAckBuffer = new byte[OrderIngressCodec.FREEZE_ACK_LENGTH];
        /**
         * 入站 WAL 信封复用缓冲：handler 内 decode（零拷贝视图）→ dispatch 全部同步完成后即可覆盖；
         * 典型信封 ~50–70 KB，初始 64 KB，按需增长。
         */
        private byte[] inboundBuffer = new byte[64 * 1024];
        /** 入站信封零拷贝视图解码器（offsets/lengths 数组与 sources 列表逐消息复用）。 */
        private final SlotWalEnvelope.DecodedView decodedView = new SlotWalEnvelope.DecodedView();
        /** Account Slot 单线程逐条 dispatch 复用：SettleFill 解码后立即消费、不跨条持有。 */
        private final AccountCommandCodec.SettleFill settleFillSlot =
                new AccountCommandCodec.SettleFill();
        /**
         * 非 null 时处于启动回放：回执等 Aeron 出站只收集到本地，不直接写 Publication。
         * 回放只允许在消费者启动前由恢复线程串行调用，故用普通字段避免每次 offer 查 ThreadLocal。
         */
        private volatile Consumer<AeronReplayOutput> replayOutputs;
        private volatile boolean running = true;

        volatile long handled;
        volatile long freezes;
        volatile long releases;
        volatile long settlements;
        volatile long deposits;
        volatile long dropped;
        volatile long decodeErrors;
        final FlowTiming freezeTiming = new FlowTiming();
        final FlowTiming settleTiming = new FlowTiming();
        final FlowTiming releaseTiming = new FlowTiming();
        final FlowTiming depositTiming = new FlowTiming();
        final LongAdder loopBusyNanos = new LongAdder();
        final LongAdder loopIdleNanos = new LongAdder();
        final LongAdder loopPollCalls = new LongAdder();
        final LongAdder loopPollFragments = new LongAdder();
        private final FlowTiming.Batch freezeBatch = new FlowTiming.Batch();
        private final FlowTiming.Batch settleBatch = new FlowTiming.Batch();
        private final FlowTiming.Batch releaseBatch = new FlowTiming.Batch();
        private final FlowTiming.Batch depositBatch = new FlowTiming.Batch();

        SlotAgent(
                int slot,
                Subscription subscription,
                Publication adminAckPublication,
                Publication orderFreezeAckWalPublication,
                AccountEngine engine,
                FundsFlowSink fundsFlowSink,
                MarketRegistry market,
                int orderSlotCount) {
            this.slot = slot;
            this.subscription = subscription;
            this.adminAckPublication = adminAckPublication;
            this.orderFreezeAckWalPublication = orderFreezeAckWalPublication;
            this.engine = engine;
            this.fundsFlowSink = fundsFlowSink;
            this.genesisState = List.copyOf(engine.exportStates());
            this.genesisEventSequence = engine.eventSequence();
            this.market = market;
            this.orderInsertApplied = new long[orderSlotCount];
            this.orderUpdateApplied = new long[orderSlotCount];
            this.thread = new Thread(this, "account-slot-" + slot);
            this.thread.setDaemon(true);
        }

        void start() {
            thread.start();
        }

        void restoreGenesis() {
            engine.restoreStates(genesisState, genesisEventSequence);
        }

        void restoreBackup(BackupRecord record, String backupJson) {
            if (record.module() != BackupModule.ACCOUNT || record.slot() != slot) {
                throw new IllegalArgumentException(
                        "account replay backup target mismatch: expected=ACCOUNT/" + slot
                                + " actual=" + record.module().code() + "/" + record.slot());
            }
            new AccountBackupCodec(engine).decodeAndRestore(backupJson, record);
        }

        /**
         * 回放一个 Account WAL 批次。WAL 批次记录不含原分发信封里的来源进度，因此这里只
         * 恢复账户状态并产生新的账户侧 applied 确认；既有 Order applied 水位已持久化在
         * consumed.commit 中，不会因本进程重启而降低。
         */
        void replay(WalBatchRecord batch, Consumer<AeronReplayOutput> outputs) {
            if (batch.slotSource() != slot
                    || batch.typeSource() != WalBatchRecord.TypeSource.ACCOUNT) {
                throw new IllegalArgumentException(
                        "account replay batch mismatch: slot=" + batch.slotSource()
                                + " type=" + batch.typeSource());
            }
            if (replayOutputs != null) {
                throw new IllegalStateException("nested account replay is not supported");
            }
            replayOutputs = outputs;
            AeronFundsFlowSink capturedFundsFlow = fundsFlowSink instanceof AeronFundsFlowSink sink
                    ? sink : null;
            if (capturedFundsFlow != null) {
                capturedFundsFlow.beginReplayOutputCapture(outputs);
            }
            try {
                for (byte[] payload : batch.records()) {
                    handled++;
                    dispatch(payload);
                }
            } finally {
                try {
                    if (capturedFundsFlow != null) {
                        // 账户引擎照常生成资金流水批次；出口在此模式下只收集为回放产出，
                        // 等 WAL 完成通知后再写回 account-funds-flow-aeron。
                        engine.flushFundsFlow();
                    } else {
                        // 非 Aeron 出口没有回放捕获能力，不能直接重放其副作用，也不能把
                        // 残留行留给正常消费后的第一批。
                        engine.discardFundsFlow();
                    }
                } finally {
                    try {
                        // 每个回放批次返回一条 applied 确认；consumedCount 在写出时统一归零。
                        byte[] ack = FreezeAckBatchRecordCodec.encode(
                                slot, batch.sequence(), batch.recordCount());
                        offer(orderFreezeAckWalPublication, ack);
                    } finally {
                        replayOutputs = null;
                        if (capturedFundsFlow != null) {
                            capturedFundsFlow.endReplayOutputCapture();
                        }
                    }
                }
            }
        }

        void clearIngressQueue() {
            long deadline = System.nanoTime() + 5_000_000_000L;
            while (subscription.imageCount() == 0 && System.nanoTime() < deadline) {
                LockSupport.parkNanos(1_000_000L);
            }
            if (subscription.imageCount() == 0) {
                throw new IllegalStateException(
                        "account ingress subscription has no image before restart clear: stream="
                                + subscription.streamId());
            }
            FragmentHandler discard = (buffer, offset, length, header) -> {
            };
            while (subscription.poll(discard, 4_096) > 0) {
                // WAL 重启申请已经关闭上游，排空到当前 image 的已发布位置。
            }
        }

        /** 在 WAL 已完成重启通知后，把一条暂存的出站消息写回原 Publication。 */
        void offerRecovered(AeronReplayOutput output) {
            byte[] payload = com.exchange.common.rpc.RestartReplayControlRecords
                    .watermarkNeutral(output.payload());
            UnsafeBuffer buffer = new UnsafeBuffer(payload);
            long result = output.publication().offer(buffer, 0, payload.length);
            if (output.bestEffort()) {
                if (result < 0L) {
                    dropped++;
                }
                return;
            }
            while (result < 0L) {
                if (result == Publication.CLOSED) {
                    dropped++;
                    throw new IllegalStateException(
                            "replay output publication closed: stream="
                                    + output.publication().streamId());
                }
                LockSupport.parkNanos(100_000L);
                result = output.publication().offer(buffer, 0, payload.length);
            }
        }

        int requestStreamId() {
            return subscription.streamId();
        }

        int adminAckStreamId() {
            return adminAckPublication.streamId();
        }

        @Override
        public void run() {
            IdleStrategy idle = AeronIdleStrategies.create();
            FragmentHandler handler = (buffer, offset, length, header) -> {
                if (length <= 0) {
                    return;
                }
                if (length > inboundBuffer.length) {
                    inboundBuffer = new byte[length];
                }
                byte[] payload = inboundBuffer;
                buffer.getBytes(offset, payload, 0, length);
                try {
                    SlotWalEnvelope.DecodedView envelope = decodedView.decode(payload, length);
                    if (envelope.slot() != slot) {
                        decodeErrors++;
                        LOG.log(Level.WARNING,
                                "account slot {0}: envelope slot mismatch {1}",
                                slot, envelope.slot());
                        return;
                    }
                    try {
                        for (int i = 0, count = envelope.recordCount(); i < count; i++) {
                            handled++;
                            dispatch(payload, envelope.recordOffset(i), envelope.recordLength(i));
                        }
                    } finally {
                        try {
                            // 一个入站 WAL 信封即一个批次边界：把本批资金流水整批刷到 Aeron 历史流。
                            engine.flushFundsFlow();
                        } finally {
                            // 无论本批是否产生 FREEZE_ACK 消息，都返回一条 freeze-ack 批次记录
                            // （批次序列号 + 消费消息数），供 WAL 释放 freeze-ack 水位。
                            applySourceProgress(envelope.sources());
                            offerFreezeAckBatchRecord(envelope.sequence(), envelope.recordCount());
                        }
                    }
                } catch (RuntimeException e) {
                    decodeErrors++;
                    LOG.log(Level.ERROR,
                            "account slot {0}: failed to decode WAL envelope", slot, e);
                }
            };
            // 一个批量信封可能超过 Aeron maxPayloadLength 被拆成多个 fragment，
            // 必须经 FragmentAssembler 重组为完整消息后再交给 handler。
            FragmentAssembler assembler = new FragmentAssembler(handler);
            while (running) {
                long busyStart = System.nanoTime();
                int fragments = subscription.poll(assembler, 256);
                flushFlowTimings();
                long busyEnd = System.nanoTime();
                loopBusyNanos.add(Math.max(0L, busyEnd - busyStart));
                loopPollCalls.increment();
                loopPollFragments.add(fragments);
                long idleStart = System.nanoTime();
                idle.idle(fragments);
                loopIdleNanos.add(Math.max(0L, System.nanoTime() - idleStart));
            }
        }

        /**
         * 向 order-freeze-ack-wal（3001）发送本入站批次的 freeze-ack 批次记录；即使本批没有
         * FREEZE 命令（未产生 FREEZE_ACK）也必须发送，WAL 据此按消费消息数回补 freeze-ack 水位。
         */
        private void offerFreezeAckBatchRecord(long sequence, int count) {
            java.util.List<FreezeAckBatchRecordCodec.OrderApplied> applied =
                    new java.util.ArrayList<>(orderInsertApplied.length);
            for (int orderSlot = 0; orderSlot < orderInsertApplied.length; orderSlot++) {
                if (orderInsertApplied[orderSlot] > 0L
                        || orderUpdateApplied[orderSlot] > 0L) {
                    applied.add(new FreezeAckBatchRecordCodec.OrderApplied(
                            orderSlot,
                            orderInsertApplied[orderSlot],
                            orderUpdateApplied[orderSlot]));
                }
            }
            byte[] record = FreezeAckBatchRecordCodec.encode(slot, sequence, count, applied);
            offer(orderFreezeAckWalPublication, record);
        }

        private void applySourceProgress(
                java.util.List<SlotWalEnvelope.SourceProgress> sources) {
            for (SlotWalEnvelope.SourceProgress source : sources) {
                if (source.orderSlot() >= orderInsertApplied.length) {
                    continue;
                }
                long[] target = source.lane() == OrderSlotBatchCodec.Lane.INSERT
                        ? orderInsertApplied : orderUpdateApplied;
                target[source.orderSlot()] =
                        Math.max(target[source.orderSlot()], source.sequence());
            }
        }

        /** 每轮 poll 把本线程的各命令流程累计耗时一次性发布到跨线程计数器。 */
        private void flushFlowTimings() {
            freezeBatch.flushTo(freezeTiming);
            settleBatch.flushTo(settleTiming);
            releaseBatch.flushTo(releaseTiming);
            depositBatch.flushTo(depositTiming);
        }

        private void dispatch(byte[] payload) {
            dispatch(payload, 0, payload.length);
        }

        private void dispatch(byte[] src, int offset, int length) {
            FlowTiming.Batch flowBatch = null;
            long startedNanos = System.nanoTime();
            try {
                byte type = AccountCommandCodec.type(src, offset, length);
                if (type == AccountCommandCodec.TYPE_SETTLE_FILL) {
                    // 最热命令：解码进本 Slot 复用实例（逐条消费、不跨条持有），不再逐条分配对象。
                    AccountCommandCodec.decodeSettleFillInto(src, offset, length, settleFillSlot);
                    flowBatch = settleBatch;
                    handleSettleFill(settleFillSlot);
                } else {
                    AccountCommandCodec.Command command =
                            AccountCommandCodec.decode(src, offset, length);
                    switch (command) {
                        case AccountCommandCodec.Freeze freeze -> {
                            flowBatch = freezeBatch;
                            handleFreeze(freeze);
                        }
                        case AccountCommandCodec.Release release -> {
                            flowBatch = releaseBatch;
                            handleRelease(release);
                        }
                        case AccountCommandCodec.SettleFill settleFill -> {
                            flowBatch = settleBatch;
                            handleSettleFill(settleFill);
                        }
                        case AccountCommandCodec.Deposit deposit -> {
                            flowBatch = depositBatch;
                            handleDeposit(deposit);
                        }
                    }
                }
            } catch (RuntimeException e) {
                decodeErrors++;
                LOG.log(Level.ERROR, "account slot {0}: failed to process command", slot, e);
            } finally {
                if (flowBatch != null) {
                    flowBatch.add(System.nanoTime() - startedNanos);
                }
            }
        }

        private void handleFreeze(AccountCommandCodec.Freeze freeze) {
            freezes++;
            byte result = engine.freeze(
                    freeze.userId(),
                    freeze.orderId(),
                    freeze.accountId(),
                    freeze.amount());
            OrderIngressCodec.encodeFreezeAckInto(
                    freeze.orderId(), freeze.freezeId(), freeze.userId(),
                    freeze.symbolId(), result, slot, freezeAckBuffer);
            offerAck(orderFreezeAckWalPublication, freezeAckBuffer);
        }

        private void handleRelease(AccountCommandCodec.Release release) {
            releases++;
            engine.release(
                    release.userId(),
                    release.orderId(),
                    release.accountId(),
                    release.amount());
        }

        private void handleSettleFill(AccountCommandCodec.SettleFill settleFill) {
            settlements++;
            engine.settle(
                    settleFill.userId(),
                    settleFill.tradeId(),
                    settleFill.orderId(),
                    settleFill.debitAccountId(),
                    settleFill.debitAmount(),
                    settleFill.creditAccountId(),
                    settleFill.creditAmount());
        }

        private void handleDeposit(AccountCommandCodec.Deposit deposit) {
            deposits++;
            int accountId = deposit.accountId();
            byte result;
            long available = 0L;
            if (accountId < 0 || accountId >= market.accountCount()
                    || deposit.userId() <= 0L || deposit.amount() <= 0L) {
                result = AccountResult.INVALID;
            } else {
                try {
                    engine.deposit(deposit.userId(), accountId, deposit.amount());
                    result = AccountResult.OK;
                    available = engine.account(deposit.userId()).available(accountId);
                } catch (RuntimeException e) {
                    result = AccountResult.INVALID;
                }
            }
            byte[] ack = AccountCommandCodec.encodeDepositAck(
                    deposit.correlationId(), result, accountId, available);
            offerAck(adminAckPublication, ack);
        }

        private void offerAck(Publication publication, byte[] payload) {
            offer(publication, payload);
        }

        /**
         * 发送回执：下游背压时无限重试，不能超时丢弃；只在关闭/Publication 关闭/消息过大时返回失败。
         */
        private boolean offer(Publication publication, byte[] payload) {
            Consumer<AeronReplayOutput> replayOutput = replayOutputs;
            if (replayOutput != null) {
                replayOutput.accept(new AeronReplayOutput(slot, publication, payload, false));
                return true;
            }
            if (payload.length > sendBuffer.capacity()) {
                dropped++;
                LOG.log(Level.ERROR, "account slot {0}: message too large: {1}", slot, payload.length);
                return false;
            }
            sendBuffer.putBytes(0, payload, 0, payload.length);
            while (running) {
                long result = publication.offer(sendBuffer, 0, payload.length);
                if (result >= 0L) {
                    return true;
                }
                if (result == Publication.CLOSED) {
                    dropped++;
                    return false;
                }
                // 背压：短暂 park 后无限重试，不设超时，不丢弃 Account 冻结回执/充值回执。
                LockSupport.parkNanos(100_000L);
            }
            dropped++;
            return false;
        }

        void close() {
            running = false;
            try {
                thread.join(2_000L);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            try {
                subscription.close();
            } catch (RuntimeException ignored) {
                // best effort
            }
            try {
                adminAckPublication.close();
            } catch (RuntimeException ignored) {
                // best effort
            }
        }
    }

}
