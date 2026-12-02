package com.me.account.service.impl;

import com.me.account.apply.AccountApplyPipeline;
import com.me.account.apply.AccountBatchCompleter;
import com.me.account.apply.FreezeBatchContext;
import com.me.account.apply.SettleBatchContext;
import com.me.account.dto.AccountApplyResult;
import com.me.account.dto.AccountOffsetSeq;
import com.me.account.dto.AccountOperationResult;
import com.me.account.dto.AeronFreezeCommandsBatch;
import com.me.account.dto.AeronSettlementBatch;
import com.me.account.dto.FundsCommand;
import com.me.account.dto.TradeSettleResult;
import com.me.account.dto.TradeSettlementCommand;
import com.me.account.mq.AccountOffsetSeqPublisher;
import com.me.account.mq.FundsFlowPublisher;
import com.me.account.mq.SeqInfoPublisher;
import com.me.account.mq.aeron.AccountFreezeAckAeronPublisher;
import com.me.aeron.PendingOffer;
import com.me.seq.protocol.LinkType;
import com.me.seq.protocol.ModuleId;
import com.me.account.service.AccountBatchLock;
import com.me.account.service.AccountEntryLock;
import com.me.account.service.AccountOperationService;
import com.me.account.service.AccountSeqWatermarks;
import com.me.account.service.AccountService;
import com.me.kafka.BatchOutput;
import com.me.kafka.DurabilityGate;
import com.me.kafka.FatalState;
import com.me.shared.event.FundsFlowEvent;
import com.me.shared.event.FundsLogType;
import com.me.shared.event.OrderFreezeResultEvent;
import com.me.shared.time.CachedClock;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.LockSupport;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.IntConsumer;
import org.springframework.beans.factory.annotation.Autowired;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

/**
 * 账户操作执行器实现。
 *
 * <p><b>批次串行 + 批内顺序执行</b>：Kafka 充值批次与 Aeron 冻结 / 清算账单由不同
 * poller 驱动，所有批次先竞争 {@code accountLock}。锁内按输入顺序逐条处理命令，处理
 * 完成后按输入顺序为每条记录自增 {@link AccountSeqWatermarks#nextOpSeq()} 并写入
 * offset-seq 映射。因此不同批次之间严格串行，批内也保持确定的输入顺序。
 *
 * <p><b>为什么不再按 slot 提交线程池</b>：批内并行只在单批业务量足够大时才划算。
 * 50 万单压测（{@code loadtest/TEST-REPORT-ACCOUNT-CONCURRENCY-500K.md}）显示：
 * 冻结链路一个 slot 任务只执行约 3.9ms，而线程池从提交到任务真正开始的协调/调度
 * 延迟约 6.9ms/任务；结算链路每个分区批次只含一个 slot，池化后没有可并行任务，
 * 提交/唤醒反而占掉约 44% 的批次墙钟。业务作业耗时比线程协调还短，批内并发收益为负，
 * 因此三条链路都改为在消费线程内顺序执行。
 *
 * <p><b>入口锁</b>：{@code me.account.commands} 入口批次在进入 {@code accountLock} 之前
 * 先获取 {@link AccountEntryLock}；冻结 / 结算内部链路不获取入口锁，因此快照等待
 * Aeron 链路水位追平时仍可继续。
 *
 * <p><b>为什么整批加锁</b>：offset-seq 的价值在于「accountSeq 的顺序就是输入记录被账户
 * 模块处理的顺序」；每条 Kafka 原生 offset 都有独立序号后，快照恢复可以精确定位每条输入。
 * 如果只锁单条命令，不同 consumer 的批次会交错执行，seq 无法用于快照恢复后的确定性重放。
 * 代价是账户写入在批次之间完全串行；在当前批量入口下账户模块只占主链路 drain 的
 * 12%~23%（顺序执行后约 12%），该串行化不是端到端瓶颈。
 *
 * <p><b>输出发布也在 accountLock 内</b>：资金流水和 offset-seq 映射在
 * {@link #accountLock} 内写入当前批次的 {@link BatchOutput}，由 committer 按 FIFO
 * 发送；冻结回执通过 Aeron 直接发委托模块。这样「状态修改 → 分配 accountSeq →
 * 发布输出」在同一个临界区内完成；输入 offset 只做诊断水位。
 *
 * <p><b>不缓存拒绝结果</b>：整批回滚后内存余额不会回滚，重投时其他批次可能已经改变余额；
 * 本类不按记录身份复现拒绝，重投会按当时的余额重新执行。结算被拒绝时仍直接抛错进入
 * fatal，等待重启与恢复。
 */
@Service
public class AccountOperationServiceImpl implements AccountOperationService, AccountBatchCompleter {

    private static final Logger log = LoggerFactory.getLogger(AccountOperationServiceImpl.class);

    /** 充值批次等待 Aeron 链路排空时，检查“已发送 <= 已分发”的轮询间隔。 */
    private static final long SETTLE_PARK_NANOS = 200_000L;

    private final AccountService accountService;
    private final FundsFlowPublisher flowPublisher;
    private final AccountOffsetSeqPublisher offsetSeqPublisher;
    /** 冻结回执 Aeron 发布器：冻结账单的唯一回执路径。 */
    private final AccountFreezeAckAeronPublisher freezeAckPublisher;
    private final SeqInfoPublisher seqInfoPublisher;
    private final FatalState fatalState;

    /**
     * 8 路 Disruptor 并行 apply；为 null 或未启用时走原有串行路径（测试 / 回放）。
     */
    private final AccountApplyPipeline applyPipeline;

    /**
     * 委托模块的发送水位，仅用于充值批次等待 Aeron 链路排空（demo 单进程）；
     * 为 null 时不做该等待（测试）。
     */

    /** 账户模块序列号变量；主序列号每条 Kafka 输入记录在 {@link #accountLock} 内自增一次。 */
    private final AccountSeqWatermarks seqWatermarks;

    /**
     * 批次级全局锁（来自 {@link AccountBatchLock}，公平可重入）：
     * 充值 / 扣账、冻结、结算三条链路的批次在这里串行，
     * 保证 accountSeq 顺序与输入记录被账户模块处理的顺序一致。
     *
     * <p>由本类的 {@code execute*} 方法在消费线程里获取；锁内完成
     * 「按输入顺序处理 → 分配 accountSeq → 发布资金流水 / 冻结回执 / offset-seq →
     * output.enqueue()」。锁在 {@code output.enqueue()} 返回后释放，<b>不覆盖</b>
     * committer 的 Kafka send / commit：runner 入队后立即 poll 下一批，
     * 提交失败由 committer 进入 fatal，不会回到本锁内重试。
     */
    private final ReentrantLock accountLock;

    /**
     * 外部入口锁：{@code me.account.commands} 消费批次必须先取得，再进入
     * {@link #accountLock}。冻结 / 结算等内部链路不获取入口锁，快照持有入口锁等待
     * 排空时不会堵死内部级联。
     */
    private final ReentrantLock commandEntryLock;

    /** 串行 / 测试用：不启用 Disruptor 并行 apply，也不做委托链路水位等待。 */
    public AccountOperationServiceImpl(
            AccountService accountService,
            AccountBatchLock accountBatchLock,
            AccountEntryLock accountEntryLock,
            FundsFlowPublisher flowPublisher,
            AccountOffsetSeqPublisher offsetSeqPublisher,
            AccountFreezeAckAeronPublisher freezeAckPublisher,
            SeqInfoPublisher seqInfoPublisher,
            FatalState fatalState,
            AccountSeqWatermarks seqWatermarks) {
        this(accountService, accountBatchLock, accountEntryLock, flowPublisher,
                offsetSeqPublisher, freezeAckPublisher, seqInfoPublisher, fatalState,
                seqWatermarks, null);
    }

    @Autowired
    public AccountOperationServiceImpl(
            AccountService accountService,
            AccountBatchLock accountBatchLock,
            AccountEntryLock accountEntryLock,
            FundsFlowPublisher flowPublisher,
            AccountOffsetSeqPublisher offsetSeqPublisher,
            AccountFreezeAckAeronPublisher freezeAckPublisher,
            SeqInfoPublisher seqInfoPublisher,
            FatalState fatalState,
            AccountSeqWatermarks seqWatermarks,
            AccountApplyPipeline applyPipeline) {
        this.accountService = accountService;
        this.accountLock = accountBatchLock.reentrantLock();
        this.commandEntryLock = accountEntryLock.reentrantLock();
        this.flowPublisher = flowPublisher;
        this.offsetSeqPublisher = offsetSeqPublisher;
        this.freezeAckPublisher = freezeAckPublisher;
        this.seqInfoPublisher = seqInfoPublisher;
        this.fatalState = fatalState;
        this.seqWatermarks = seqWatermarks;
        this.applyPipeline = applyPipeline;
        if (applyPipeline != null) {
            // pipeline 的 handler 线程在 phase 59 才启动，这里注册不会提前回调。
            applyPipeline.setCompleter(this);
        }
    }

    /** 并行 apply 是否可用：pipeline 存在、配置启用且已启动。 */
    private boolean parallelApply(BatchOutput output) {
        return applyPipeline != null
                && applyPipeline.enabled()
                && applyPipeline.isRunning()
                && !output.discard();
    }

    @Override
    public AccountOperationResult executeCommands(
            List<ConsumerRecord<String, FundsCommand>> records, BatchOutput output) {
        if (records == null || records.isEmpty()) {
            return AccountOperationResult.empty();
        }
        // 入口锁必须早于 accountLock：快照按「入口锁 → 模块锁」获取。
        commandEntryLock.lock();
        try {
            if (!parallelApply(output)) {
                accountLock.lock();
                try {
                    return executeCommandsLocked(records, output);
                } finally {
                    accountLock.unlock();
                }
            }
            return executeCommandsAfterDrain(records, output);
        } finally {
            commandEntryLock.unlock();
        }
    }

    /**
     * 并行 apply 启用时，充值批次要排在所有已分发的 freeze/settle 之后：
     *
     * <p>先拿 accountLock，再在锁内等强配对成立：
     * {@code recvFreezeSeq == sendFreezeAckSeq}、{@code recvSettleSeq == sendSettleAckSeq}
     * 且 apply pipeline 在途清空。流水线的 apply/epilogue 不需要 accountLock，
     * 所以持锁等待不会阻止这些批次完成；这与等待 order 侧 {@code sendFreezeSeq}
     * （要求 poller 在锁内分发新帧）不同，不会出现「poller 等锁、recv 永远追不上」的死锁。
     *
     * <p>等同于把充值插在账户模块「已接收（已分发）」边界之后：poller 此时可能还
     * decode 了新帧但等不到 accountLock，这些帧会在充值之后分发/apply。
     */
    private AccountOperationResult executeCommandsAfterDrain(
            List<ConsumerRecord<String, FundsCommand>> records, BatchOutput output) {
        long deadline = System.nanoTime()
                + TimeUnit.MILLISECONDS.toNanos(applyPipeline.quiesceTimeoutMillis());
        accountLock.lock();
        try {
            awaitLinksAcked(deadline);
            return executeCommandsLocked(records, output);
        } finally {
            accountLock.unlock();
        }
    }

    /** 锁内等待：已分发的冻/清批次全部完成并推进发送对标号，且在途批次清空。 */
    private void awaitLinksAcked(long deadline) {
        while (seqWatermarks.recvFreezeSeq() != seqWatermarks.sendFreezeAckSeq()
                || seqWatermarks.recvSettleSeq() != seqWatermarks.sendSettleAckSeq()
                || !applyPipeline.inFlightEmpty()) {
            if (System.nanoTime() >= deadline) {
                throw new IllegalStateException("account freeze/settle batches did not ack "
                        + "before recharge: recvFreezeSeq=" + seqWatermarks.recvFreezeSeq()
                        + ", sendFreezeAckSeq=" + seqWatermarks.sendFreezeAckSeq()
                        + ", recvSettleSeq=" + seqWatermarks.recvSettleSeq()
                        + ", sendSettleAckSeq=" + seqWatermarks.sendSettleAckSeq()
                        + ", inFlight=" + applyPipeline.inFlightCount());
            }
            LockSupport.parkNanos(SETTLE_PARK_NANOS);
        }
    }

    /** 调用方必须已持有 accountLock。 */
    private AccountOperationResult executeCommandsLocked(
            List<ConsumerRecord<String, FundsCommand>> records, BatchOutput output) {
        try {
            if (fatalState.isFatal()) {
                throw new IllegalStateException("[" + getClass().getSimpleName()
                        + "] engine is fatal; refusing batch");
            }
            FundsFlowEvent[] outcomes = new FundsFlowEvent[records.size()];
            executeBatch(records.size(),
                    position -> outcomes[position] = handleCommand(records.get(position)));

            List<FundsFlowEvent> flows = new ArrayList<>(records.size());
            for (FundsFlowEvent flow : outcomes) {
                if (flow != null) {
                    flows.add(flow);
                }
            }
            List<AccountOffsetSeq> offsets = offsets(records);
            AccountOperationResult result = new AccountOperationResult(offsets, flows, Map.of());
            bufferOutputs(output, result);
            // 锁内直接路由到模块提交队列：BatchOutput.enqueue -> ModuleCommitPipeline.enqueue -> queue.put。
            output.enqueue();
            return result;
        } catch (RuntimeException e) {
            // 在释放锁之前进入全局 fatal，下一批拿到锁会看到 fatal 并退出。
            markFatal(output, e);
            throw e;
        }
    }

    @Override
    public AccountOperationResult executeFreezeCommands(
            AeronFreezeCommandsBatch batch, BatchOutput output) {
        if (batch == null || batch.msgList().isEmpty()) {
            return AccountOperationResult.empty();
        }
        if (parallelApply(output)) {
            return dispatchFreezeParallel(batch, output);
        }
        return executeFreezeCommandsInternal(batch, output);
    }

    /**
     * 并行路径：accountLock 内完成 linkSeq 去重 / opSeq 分配 / 8 个子包发布后立即返回。
     * apply 与聚合由 slot handler 完成；完成顺序 == opSeq 顺序。
     */
    private AccountOperationResult dispatchFreezeParallel(
            AeronFreezeCommandsBatch batch, BatchOutput output) {
        try {
            accountLock.lock();
            try {
                if (fatalState.isFatal()) {
                    throw new IllegalStateException("[" + getClass().getSimpleName()
                            + "] engine is fatal; refusing freeze batch");
                }
                long linkSeq = batch.linkSeq();
                long appliedLinkSeq = seqWatermarks.recvFreezeSeq();
                if (linkSeq <= appliedLinkSeq) {
                    log.warn("duplicate aeron freeze batch ignored: linkSeq={}, appliedLinkSeq={}",
                            linkSeq, appliedLinkSeq);
                    return AccountOperationResult.empty();
                }
                if (linkSeq > appliedLinkSeq + 1) {
                    log.warn("aeron freeze link gap: expected linkSeq={}, actual={}",
                            appliedLinkSeq + 1, linkSeq);
                }
                seqWatermarks.observeRecvFreezeSeq(linkSeq);
                long opSeq = seqWatermarks.nextOpSeq();
                applyPipeline.dispatchFreeze(opSeq, batch, output);
            } finally {
                accountLock.unlock();
            }
            return AccountOperationResult.empty();
        } catch (RuntimeException e) {
            markFatal(output, e);
            throw e;
        }
    }

    private AccountOperationResult executeFreezeCommandsInternal(
            AeronFreezeCommandsBatch batch, BatchOutput output) {
        PendingOffer ackOffer = null;
        AccountOperationResult result;
        accountLock.lock();
        try {
            if (fatalState.isFatal()) {
                throw new IllegalStateException("[" + getClass().getSimpleName()
                        + "] engine is fatal; refusing batch");
            }
            long linkSeq = batch.linkSeq();
            long appliedLinkSeq = seqWatermarks.recvFreezeSeq();
            if (linkSeq <= appliedLinkSeq) {
                log.warn("duplicate aeron freeze batch ignored: linkSeq={}, appliedLinkSeq={}",
                        linkSeq, appliedLinkSeq);
                return AccountOperationResult.empty();
            }
            if (linkSeq > appliedLinkSeq + 1) {
                log.warn("aeron freeze link gap: expected linkSeq={}, actual={}",
                        appliedLinkSeq + 1, linkSeq);
            }
            // 先推进接收序列号，再按主序列号执行本批冻结。
            seqWatermarks.observeRecvFreezeSeq(linkSeq);
            long opSeq = seqWatermarks.nextOpSeq();

            List<FundsFlowEvent> flows = new ArrayList<>(batch.msgList().size());
            List<OrderFreezeResultEvent> results = new ArrayList<>(batch.msgList().size());
            for (FundsCommand command : batch.msgList()) {
                if (command == null || command.logType() != FundsLogType.ORDER_FREEZE) {
                    log.warn("non-freeze command on aeron freeze link ignored: linkSeq={}, "
                            + "command={}", linkSeq, command);
                    continue;
                }
                AccountApplyResult applied = accountService.apply(command);
                if (!applied.success()) {
                    results.add(freezeResult(command, false, applied.reason()));
                } else {
                    flows.add(applied.flowEvent());
                    results.add(freezeResult(command, true, null));
                }
            }
            Map<String, List<OrderFreezeResultEvent>> freezeResults = new LinkedHashMap<>();
            if (!results.isEmpty()) {
                freezeResults.put(freezeResultKey(batch.symbol()), results);
            }
            result = new AccountOperationResult(List.of(), flows, freezeResults);

            if (output.discard()) {
                // 序列号回放：只更新账户状态与 seq，不发送流水 / ack / 不做持久化核对。
                bufferOutputs(output, batch.symbol(), result);
                return result;
            }

            // 对手方 ORDER/FREEZE WAL 的持久化确认交给 committer / 回执 offer：
            // 业务线程只挂 gate，不在 accountLock 内等待 fsync。
            DurabilityGate gate = durabilityGate(ModuleId.ORDER, LinkType.FREEZE.id(), linkSeq);
            // 本批业务输出：整批冻结流水封装为一条 FundsFlowBatch（key=symbol）+ seq-info manifest。
            // 两者只缓冲到 BatchOutput；committer 真正 send 前会 await gate。
            flowPublisher.bufferFlows(output, batch.symbol(), flows);
            seqInfoPublisher.bufferManifest(output, opSeq, flows.size());
            output.durabilityGate(gate);
            output.enqueue();

            long ackSeq = nextFreezeAckSeq(batch.linkSeq());
            // 冻结回执只约束「先把 WAL 记录发给序列号模块，再发 2003」：
            // 锁外 offerAck 的顺序就是 offerSeqFrame → offerAckFrame，不等待持久化。
            // 持久化 gate 只用于本批 Kafka 输出（资金流水 / seq-info）。
            ackOffer = freezeAckPublisher.preparePublish(opSeq, ackSeq,
                    batch.kafkaTopicId(), batch.kafkaPartition(), batch.kafkaOffset(),
                    batch.symbol(), results);
        } catch (RuntimeException e) {
            // 在释放锁之前进入全局 fatal，下一批拿到锁会看到 fatal 并退出。
            markFatal(output, e);
            throw e;
        } finally {
            accountLock.unlock();
        }
        runOffer(ackOffer, output);
        return result;
    }

    @Override
    public AccountOperationResult executeSettlements(
            AeronSettlementBatch batch, BatchOutput output) {
        if (batch == null || batch.msgList().isEmpty()) {
            return AccountOperationResult.empty();
        }
        if (parallelApply(output) && AccountApplyPipeline.supportsSettleBatch(batch)) {
            return dispatchSettleParallel(batch, output);
        }
        return executeSettlementsInternal(batch, output);
    }

    /** 并行路径：accountLock 内去重 / 分 opSeq / 发布 8 个子包后立即返回。 */
    private AccountOperationResult dispatchSettleParallel(
            AeronSettlementBatch batch, BatchOutput output) {
        try {
            accountLock.lock();
            try {
                if (fatalState.isFatal()) {
                    throw new IllegalStateException("[" + getClass().getSimpleName()
                            + "] engine is fatal; refusing settlement batch");
                }
                long linkSeq = batch.linkSeq();
                long appliedLinkSeq = seqWatermarks.recvSettleSeq();
                if (linkSeq <= appliedLinkSeq) {
                    log.warn("duplicate aeron settlement batch ignored: linkSeq={}, "
                            + "appliedLinkSeq={}", linkSeq, appliedLinkSeq);
                    return AccountOperationResult.empty();
                }
                if (linkSeq > appliedLinkSeq + 1) {
                    log.warn("aeron settlement link gap: expected linkSeq={}, actual={}",
                            appliedLinkSeq + 1, linkSeq);
                }
                seqWatermarks.observeRecvSettleSeq(linkSeq);
                long opSeq = seqWatermarks.nextOpSeq();
                applyPipeline.dispatchSettle(opSeq, batch, output);
            } finally {
                accountLock.unlock();
            }
            return AccountOperationResult.empty();
        } catch (RuntimeException e) {
            markFatal(output, e);
            throw e;
        }
    }

    private AccountOperationResult executeSettlementsInternal(
            AeronSettlementBatch batch, BatchOutput output) {
        accountLock.lock();
        try {
            if (fatalState.isFatal()) {
                throw new IllegalStateException("[" + getClass().getSimpleName()
                        + "] engine is fatal; refusing batch");
            }
            long linkSeq = batch.linkSeq();
            long appliedLinkSeq = seqWatermarks.recvSettleSeq();
            if (linkSeq <= appliedLinkSeq) {
                log.warn("duplicate aeron settlement batch ignored: linkSeq={}, "
                        + "appliedLinkSeq={}", linkSeq, appliedLinkSeq);
                return AccountOperationResult.empty();
            }
            if (linkSeq > appliedLinkSeq + 1) {
                log.warn("aeron settlement link gap: expected linkSeq={}, actual={}",
                        appliedLinkSeq + 1, linkSeq);
            }
            // 先推进接收序列号，再按主序列号执行本批清算。
            seqWatermarks.observeRecvSettleSeq(linkSeq);
            // 这条清算账单作为一次账户操作，分配主序列号；后续结算回执链路使用。
            long opSeq = seqWatermarks.nextOpSeq();

            List<FundsFlowEvent> flows = new ArrayList<>(batch.msgList().size() * 4);
            for (TradeSettlementCommand command : batch.msgList()) {
                if (command == null) {
                    log.warn("null settlement command ignored: linkSeq={}", linkSeq);
                    continue;
                }
                TradeSettleResult settled = accountService.settle(command);
                if (!settled.success()) {
                    log.error("aeron trade settlement rejected: opSeq={}, linkSeq={}, "
                                    + "requestId={}, reason={}", opSeq, linkSeq,
                            command.requestId(), settled.reason());
                    throw new IllegalStateException("trade settlement rejected at account "
                            + "opSeq=" + opSeq + ": " + settled.reason());
                }
                flows.addAll(settled.flowEvents());
            }
            if (output.discard()) {
                // 序列号回放：只更新账户状态与 seq，不发送流水 / 不做持久化核对。
                AccountOperationResult result =
                        new AccountOperationResult(List.of(), flows, Map.of());
                bufferOutputs(output, batch.symbol(), result);
                return result;
            }
            // 强对标：清算即使没有真实回执，sendSettleAckSeq 也必须与输入 linkSeq 同号推进。
            nextSettleAckSeq(linkSeq);
            // 对手方 ORDER/SETTLE WAL 的持久化确认交给 committer，不在 accountLock 内等待。
            DurabilityGate gate = durabilityGate(ModuleId.ORDER, LinkType.SETTLE.id(), linkSeq);
            AccountOperationResult result =
                    new AccountOperationResult(List.of(), flows, Map.of());
            // 本批业务输出：整批结算流水封装为一条 FundsFlowBatch（key=symbol）+ seq-info manifest。
            bufferOutputs(output, batch.symbol(), result);
            seqInfoPublisher.bufferManifest(output, opSeq, flows.size());
            output.durabilityGate(gate);
            output.enqueue();
            return result;
        } catch (RuntimeException e) {
            // 在释放锁之前进入全局 fatal，下一批拿到锁会看到 fatal 并退出。
            markFatal(output, e);
            throw e;
        } finally {
            accountLock.unlock();
        }
    }

    // ------------------------------------------------------------------
    // 并行 apply 的第 8 个 slot 完成后的聚合/发出
    // ------------------------------------------------------------------

    @Override
    public void completeFreeze(FreezeBatchContext context) {
        AeronFreezeCommandsBatch batch = context.batch();
        List<FundsCommand> commands = context.commands();
        List<FundsFlowEvent> flows = new ArrayList<>(commands.size());
        List<OrderFreezeResultEvent> results = new ArrayList<>(commands.size());
        for (int index = 0; index < commands.size(); index++) {
            FundsCommand command = commands.get(index);
            if (command == null || command.logType() != FundsLogType.ORDER_FREEZE) {
                log.warn("non-freeze command on aeron freeze link ignored: linkSeq={}, "
                        + "command={}", batch.linkSeq(), command);
                continue;
            }
            AccountApplyResult applied = context.applied()[index];
            if (applied == null) {
                throw new IllegalStateException("missing freeze apply result: linkSeq="
                        + batch.linkSeq() + ", index=" + index);
            }
            if (!applied.success()) {
                results.add(freezeResult(command, false, applied.reason()));
            } else {
                flows.add(applied.flowEvent());
                results.add(freezeResult(command, true, null));
            }
        }
        if (context.output().discard()) {
            return;
        }
        DurabilityGate gate = durabilityGate(ModuleId.ORDER, LinkType.FREEZE.id(), batch.linkSeq());
        flowPublisher.bufferFlows(context.output(), batch.symbol(), flows);
        seqInfoPublisher.bufferManifest(context.output(), context.opSeq(), flows.size());
        context.output().durabilityGate(gate);
        context.output().enqueue();

        long ackSeq = nextFreezeAckSeq(batch.linkSeq());
        PendingOffer ackOffer = freezeAckPublisher.preparePublish(context.opSeq(), ackSeq,
                batch.kafkaTopicId(), batch.kafkaPartition(), batch.kafkaOffset(),
                batch.symbol(), results);
        runOffer(ackOffer, context.output());
    }

    @Override
    public void completeSettle(SettleBatchContext context) {
        AeronSettlementBatch batch = context.batch();
        List<TradeSettlementCommand> commands = context.commands();
        List<FundsFlowEvent> flows = new ArrayList<>(commands.size() * 4);
        for (int index = 0; index < commands.size(); index++) {
            TradeSettlementCommand command = commands.get(index);
            if (command == null) {
                log.warn("null settlement command ignored: linkSeq={}", batch.linkSeq());
                continue;
            }
            TradeSettleResult settled = context.settled()[index];
            if (settled == null) {
                throw new IllegalStateException("missing settlement apply result: linkSeq="
                        + batch.linkSeq() + ", index=" + index);
            }
            if (!settled.success()) {
                log.error("aeron trade settlement rejected: opSeq={}, linkSeq={}, "
                                + "requestId={}, reason={}", context.opSeq(), batch.linkSeq(),
                        command.requestId(), settled.reason());
                throw new IllegalStateException("trade settlement rejected at account "
                        + "opSeq=" + context.opSeq() + ": " + settled.reason());
            }
            flows.addAll(settled.flowEvents());
        }
        // 强对标：清算即使没有真实回执，sendSettleAckSeq 也必须与输入 linkSeq 同号推进。
        nextSettleAckSeq(batch.linkSeq());
        AccountOperationResult result =
                new AccountOperationResult(List.of(), flows, Map.of());
        bufferOutputs(context.output(), batch.symbol(), result);
        seqInfoPublisher.bufferManifest(context.output(), context.opSeq(), flows.size());
        DurabilityGate gate = durabilityGate(ModuleId.ORDER, LinkType.SETTLE.id(), batch.linkSeq());
        context.output().durabilityGate(gate);
        context.output().enqueue();
    }

    private DurabilityGate durabilityGate(ModuleId module, int linkType, long linkSeq) {
        return new DurabilityGate(module, linkType, linkSeq);
    }

    private void markFatal(BatchOutput output, RuntimeException error) {
        fatalState.markFatal(
                output == null ? getClass().getSimpleName() : output.source(), error);
    }

    /**
     * 执行锁内准备好的冻结回执发送，必须在释放 accountLock 之后调用；
     * 冻结 poller 单线程消费，回执 linkSeq 顺序不变。
     */
    private void runOffer(PendingOffer offer, BatchOutput output) {
        if (offer == null) {
            return;
        }
        try {
            offerAck(offer);
        } catch (RuntimeException e) {
            markFatal(output, e);
            throw e;
        }
    }

    /** 执行一条冻结回执 offer：先发序列号模块的 WAL，再发委托模块的 2003 回执。 */
    private void offerAck(PendingOffer offer) {
        freezeAckPublisher.offerSeqFrame(offer.seqFrame(), offer.opSeq());
        freezeAckPublisher.offerAckFrame(offer.targetFrame(), offer.opSeq());
    }

    /**
     * 在 accountLock 内把本批 Kafka 输出缓冲到 {@link BatchOutput}：账户资金流水、
     * offset-seq 映射。
     *
     * <p>这里不直接发 Kafka；模块 committer 真正 send 前会执行 output 上挂的持久化 gate。
     * 冻结回执不走 Kafka，由 {@link #freezeAckPublisher} 直接发 Aeron。
     */
    private void bufferOutputs(BatchOutput output, AccountOperationResult result) {
        bufferOutputs(output, null, result);
    }

    private void bufferOutputs(BatchOutput output, String symbol, AccountOperationResult result) {
        if (!result.flows().isEmpty()) {
            flowPublisher.bufferFlows(output, symbol, result.flows());
        }
        offsetSeqPublisher.bufferOffsets(output, result);
    }

    @Override
    public long currentSeq() {
        return seqWatermarks.opSeq();
    }

    @Override
    public void restoreSeq(long seq) {
        seqWatermarks.restoreOpSeq(seq);
    }

    /**
     * 在消费线程内按输入顺序执行本批全部命令。
     *
     * <p><b>为什么删掉线程池</b>：业务作业耗时比线程协调短，并发收益为负。
     * 50 万单压测（{@code loadtest/TEST-REPORT-ACCOUNT-CONCURRENCY-500K.md}）显示：
     * 冻结链路一个 slot 任务只执行约 3.9ms，而线程池从提交到任务真正开始的
     * 协调/调度延迟约 6.9ms/任务；结算链路每个分区批次只含一个 slot，池化后
     * 没有可并行任务，提交/唤醒反而占掉约 44% 的批次墙钟。三条账户链路合计
     * 并发收益率 -62%，因此改回在消费线程内顺序执行。
     *
     * <p>顺序执行天然保持输入顺序；slot 级互斥仍由 {@link AccountService} 的账户锁保证。
     */
    private void executeBatch(int itemCount, IntConsumer action) {
        for (int position = 0; position < itemCount; position++) {
            action.accept(position);
        }
    }

    // ------------------------------------------------------------------
    // 充值 / 扣账
    // ------------------------------------------------------------------

    private FundsFlowEvent handleCommand(ConsumerRecord<String, FundsCommand> record) {
        AccountApplyResult result = accountService.apply(record.value());
        if (!result.success()) {
            log.warn("account command rejected: topic={}, partition={}, offset={}, key={}, "
                            + "reason={}, command={}",
                    record.topic(), record.partition(), record.offset(), record.key(),
                    result.reason(), record.value());
            return null;
        }
        return result.flowEvent();
    }

    private static OrderFreezeResultEvent freezeResult(FundsCommand command,
                                                       boolean success, String reason) {
        return new OrderFreezeResultEvent(
                command.requestId(),
                command.refId(),
                command.userId(),
                command.currency(),
                command.amount(),
                success,
                reason,
                CachedClock.now());
    }

    private static String freezeResultKey(String symbol) {
        return symbol == null || symbol.isBlank() ? BatchOutput.BATCH_KEY : symbol;
    }

    /**
     * 强对标校验：冻结回执的 ack 序号必须等于输入 linkSeq。
     *
     * <p>recvFreezeSeq 收到 N，处理完发出的 2003 回执 linkSeq 必须是 N；如果输入链路
     * 出现空洞（expected 存在但实际是别的号），继续按 +1 发送会让回执号与输入号错位，
     * 直接抛错进入 fatal，避免发出无法对齐的回执。
     */
    private long nextFreezeAckSeq(long inputLinkSeq) {
        long expected = seqWatermarks.sendFreezeAckSeq() + 1;
        if (inputLinkSeq != expected) {
            throw new IllegalStateException("freeze ack linkSeq mismatch: input=" + inputLinkSeq
                    + ", expected=" + expected + ", sendFreezeAckSeq="
                    + seqWatermarks.sendFreezeAckSeq());
        }
        return seqWatermarks.nextSendFreezeAckSeq();
    }

    /**
     * 强对标校验：清算结果即使不发送真实回执，sendSettleAckSeq 也必须与输入 linkSeq
     * 同号推进（recvSettleSeq N ↔ sendSettleAckSeq N），保持两条链路 1:1。
     */
    private long nextSettleAckSeq(long inputLinkSeq) {
        long expected = seqWatermarks.sendSettleAckSeq() + 1;
        if (inputLinkSeq != expected) {
            throw new IllegalStateException("settle ack linkSeq mismatch: input=" + inputLinkSeq
                    + ", expected=" + expected + ", sendSettleAckSeq="
                    + seqWatermarks.sendSettleAckSeq());
        }
        return seqWatermarks.nextSendSettleAckSeq();
    }

    // ------------------------------------------------------------------
    // 公共辅助
    // ------------------------------------------------------------------

    /**
     * 本批每条 Kafka 输入记录与自己的全局 seq 的映射；按 ConsumerRecord 输入顺序，
     * 每条记录自增一次。
     *
     * <p>之前是“一个批次一个 seq，批内所有记录共用”；改为每条记录独立 seq 后，
     * 任意 Kafka 原生 offset 都能反查到唯一的 accountSeq。
     */
    private List<AccountOffsetSeq> offsets(List<? extends ConsumerRecord<?, ?>> records) {
        List<AccountOffsetSeq> offsets = new ArrayList<>(records.size());
        for (ConsumerRecord<?, ?> record : records) {
            offsets.add(new AccountOffsetSeq(
                    record.topic(), record.partition(), record.offset(),
                    seqWatermarks.nextOpSeq()));
        }
        return offsets;
    }

}
