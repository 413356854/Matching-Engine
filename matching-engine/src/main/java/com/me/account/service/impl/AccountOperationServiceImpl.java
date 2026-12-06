package com.me.account.service.impl;

import com.me.account.apply.AccountApplyPipeline;
import com.me.account.apply.AccountBatchCompleter;
import com.me.account.apply.FreezeBatchContext;
import com.me.account.apply.SettleBatchContext;
import com.me.account.dto.AccountApplyResult;
import com.me.account.dto.AccountOffsetSeq;
import com.me.account.dto.AccountOperationResult;
import com.me.account.dto.AeronDepositCommandsBatch;
import com.me.account.dto.AeronFreezeCommandsBatch;
import com.me.account.dto.AeronSettlementBatch;
import com.me.account.dto.FundsCommand;
import com.me.account.dto.TradeSettleResult;
import com.me.account.dto.TradeSettlementCommand;
import com.me.account.mq.AccountOffsetSeqPublisher;
import com.me.account.mq.FundsFlowPublisher;
import com.me.account.mq.SeqInfoPublisher;
import com.me.account.mq.aeron.AccountFreezeAckAeronPublisher;
import com.me.account.mq.aeron.AccountQueueGate;
import com.me.aeron.PendingOffer;
import com.me.seq.protocol.LinkType;
import com.me.seq.protocol.ModuleId;
import com.me.seq.protocol.QueueFrameCodec;
import com.me.seq.protocol.WalRecord;
import com.me.account.service.AccountBatchLock;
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
import java.util.concurrent.locks.ReentrantLock;
import org.springframework.beans.factory.annotation.Autowired;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

/**
 * 账户操作执行器实现。
 *
 * <p><b>批次串行 + 批内顺序执行</b>：Aeron 冻结 / 清算 / admin 充提账单由账户 poller
 * 驱动，所有批次先竞争 {@code accountLock}。锁内按输入顺序逐条处理命令，并分配
 * {@link AccountSeqWatermarks#nextOpSeq()}；APPLY_ORDER journal 记录 opSeq 与输入
 * linkSeq 的对应关系，供快照恢复后按原始执行顺序重放。
 *
 * <p><b>为什么不再按 slot 提交线程池</b>：批内并行只在单批业务量足够大时才划算。
 * 50 万单压测（{@code loadtest/TEST-REPORT-ACCOUNT-CONCURRENCY-500K.md}）显示：
 * 冻结链路一个 slot 任务只执行约 3.9ms，而线程池从提交到任务真正开始的协调/调度
 * 延迟约 6.9ms/任务；结算链路每个分区批次只含一个 slot，池化后没有可并行任务，
 * 提交/唤醒反而占掉约 44% 的批次墙钟。业务作业耗时比线程协调还短，批内并发收益为负，
 * 因此三条链路都改为在消费线程内顺序执行。
 *
 * <p><b>为什么整批加锁</b>：accountSeq 的顺序就是输入被账户模块处理的顺序；
 * APPLY_ORDER journal 只在这个临界区内写入，重放据此恢复跨链路顺序。代价是账户写入
 * 在批次之间完全串行；在当前批量入口下账户模块只占主链路 drain 的 12%~23%
 * （顺序执行后约 12%），该串行化不是端到端瓶颈。
 *
 * <p><b>输出发布也在 accountLock 内</b>：资金流水在 {@link #accountLock} 内写入当前
 * 批次的 {@link BatchOutput}，由 committer 按 FIFO 发送；冻结回执通过 Aeron 直接发
 * 委托模块。这样「状态修改 → 分配 accountSeq → 发布输出」在同一个临界区内完成。
 *
 * <p><b>不缓存拒绝结果</b>：整批回滚后内存余额不会回滚，重投时其他批次可能已经改变余额；
 * 本类不按记录身份复现拒绝，重投会按当时的余额重新执行。结算被拒绝时仍直接抛错进入
 * fatal，等待重启与恢复。
 */
@Service
public class AccountOperationServiceImpl implements AccountOperationService, AccountBatchCompleter {

    private static final Logger log = LoggerFactory.getLogger(AccountOperationServiceImpl.class);

    private final AccountService accountService;
    private final FundsFlowPublisher flowPublisher;
    private final AccountOffsetSeqPublisher offsetSeqPublisher;
    /** 冻结回执 Aeron 发布器：冻结账单的唯一回执路径，同时承载 APPLY_ORDER journal。 */
    private final AccountFreezeAckAeronPublisher freezeAckPublisher;
    private final SeqInfoPublisher seqInfoPublisher;
    private final FatalState fatalState;

    /**
     * 8 路 Disruptor 并行 apply；为 null 或未启用时走原有串行路径（测试 / 回放）。
     */
    private final AccountApplyPipeline applyPipeline;

    /** 账户模块序列号变量；主序列号每批在 {@link #accountLock} 内自增一次。 */
    private final AccountSeqWatermarks seqWatermarks;

    /**
     * freeze / settle 消费侧与 freeze-ack 产出侧的队列开关。
     *
     * <p>生产环境由 Spring 注入单例，默认关闭；单元测试 / 串行构造器使用一个已打开的
     * 独立实例，避免测试必须额外操作开关。
     */
    private final AccountQueueGate queueGate;

    /**
     * 批次级全局锁（来自 {@link AccountBatchLock}，公平可重入）：
     * 冻结、清算、充提三条链路的批次在这里串行，保证 accountSeq 顺序与输入被账户模块
     * 处理的顺序一致。
     *
     * <p>由本类的 {@code execute*} 方法在消费线程里获取；锁内完成
     * 「按输入顺序处理 → 分配 accountSeq → 写 APPLY_ORDER journal → 发布资金流水 /
     * 冻结回执 → output.enqueue()」。锁在 {@code output.enqueue()} 返回后释放，<b>不覆盖</b>
     * committer 的 Kafka send / commit：poller 入队后立即处理下一批，
     * 提交失败由 committer 进入 fatal，不会回到本锁内重试。
     */
    private final ReentrantLock accountLock;

    /** 串行 / 测试用：不启用 Disruptor 并行 apply。 */
    public AccountOperationServiceImpl(
            AccountService accountService,
            AccountBatchLock accountBatchLock,
            FundsFlowPublisher flowPublisher,
            AccountOffsetSeqPublisher offsetSeqPublisher,
            AccountFreezeAckAeronPublisher freezeAckPublisher,
            SeqInfoPublisher seqInfoPublisher,
            FatalState fatalState,
            AccountSeqWatermarks seqWatermarks) {
        this(accountService, accountBatchLock, flowPublisher, offsetSeqPublisher,
                freezeAckPublisher, seqInfoPublisher, fatalState, seqWatermarks, null,
                readyQueueGate());
    }

    @Autowired
    public AccountOperationServiceImpl(
            AccountService accountService,
            AccountBatchLock accountBatchLock,
            FundsFlowPublisher flowPublisher,
            AccountOffsetSeqPublisher offsetSeqPublisher,
            AccountFreezeAckAeronPublisher freezeAckPublisher,
            SeqInfoPublisher seqInfoPublisher,
            FatalState fatalState,
            AccountSeqWatermarks seqWatermarks,
            AccountApplyPipeline applyPipeline,
            AccountQueueGate queueGate) {
        this.accountService = accountService;
        this.accountLock = accountBatchLock.reentrantLock();
        this.flowPublisher = flowPublisher;
        this.offsetSeqPublisher = offsetSeqPublisher;
        this.freezeAckPublisher = freezeAckPublisher;
        this.seqInfoPublisher = seqInfoPublisher;
        this.fatalState = fatalState;
        this.seqWatermarks = seqWatermarks;
        this.applyPipeline = applyPipeline;
        this.queueGate = queueGate;
        if (applyPipeline != null) {
            // pipeline 的 handler 线程在 phase 59 才启动，这里注册不会提前回调。
            applyPipeline.setCompleter(this);
        }
    }

    /** 测试 / 串行路径：开关默认打开，等价于队列始终可消费 / 可产出。 */
    private static AccountQueueGate readyQueueGate() {
        AccountQueueGate gate = new AccountQueueGate();
        gate.setReady(true);
        return gate;
    }

    /** 并行 apply 是否可用：pipeline 存在、配置启用且已启动；回放路径强制串行。 */
    private boolean parallelApply(BatchOutput output) {
        return applyPipeline != null
                && applyPipeline.enabled()
                && applyPipeline.isRunning()
                && output.live();
    }

    @Override
    public AccountOperationResult executeFreezeCommands(
            AeronFreezeCommandsBatch batch, BatchOutput output) {
        if (batch == null || batch.msgList().isEmpty()) {
            return AccountOperationResult.empty();
        }
        if (output.live()) {
            // 正常路径每批都会产出 2003 回执；队列关闭时在 apply 之前就拒绝，
            // 避免状态已改、却在 nextFreezeAckSeq 才失败。回放只恢复状态、不产出回执。
            requireQueueEnabled("freeze-ack");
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
                publishApplyOrder(opSeq, ModuleId.ORDER, LinkType.FREEZE, linkSeq, output);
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
            publishApplyOrder(opSeq, ModuleId.ORDER, LinkType.FREEZE, linkSeq, output);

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
            result = new AccountOperationResult(
                    List.of(AccountOffsetSeq.aeron(opSeq, linkSeq)), flows, freezeResults);

            if (!output.live()) {
                // 序列号回放：只更新账户状态与 seq，不发送 ack / 不做持久化核对。
                // replay 模式仍把 Kafka 输出（流水 / offset-seq / seq-info）交给 committer，
                // 由队列开关 + offset_seq 归档水位决定是否投递；discard 模式不收集任何输出。
                bufferOutputs(output, batch.symbol(), result);
                if (output.replay()) {
                    seqInfoPublisher.bufferManifest(output, opSeq, flows.size());
                    output.enqueue();
                }
                return result;
            }

            // 对手方 ORDER/FREEZE WAL 的持久化确认交给 committer / 回执 offer：
            // 业务线程只挂 gate，不在 accountLock 内等待 fsync。
            DurabilityGate gate = durabilityGate(ModuleId.ORDER, LinkType.FREEZE.id(), linkSeq);
            // 本批业务输出：资金流水 + offset-seq 映射 + seq-info manifest。
            // 三者只缓冲到 BatchOutput；committer 真正 send 前会 await gate。
            bufferOutputs(output, batch.symbol(), result);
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
                publishApplyOrder(opSeq, ModuleId.ORDER, LinkType.SETTLE, linkSeq, output);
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
            publishApplyOrder(opSeq, ModuleId.ORDER, LinkType.SETTLE, linkSeq, output);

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
            if (!output.live()) {
                // 序列号回放：只更新账户状态与 seq，不发送流水 ack / 不做持久化核对。
                // replay 模式仍把清算流水 / offset-seq / seq-info 交给 committer 投递。
                AccountOperationResult result = new AccountOperationResult(
                        List.of(AccountOffsetSeq.aeron(opSeq, linkSeq)), flows, Map.of());
                bufferOutputs(output, batch.symbol(), result);
                if (output.replay()) {
                    seqInfoPublisher.bufferManifest(output, opSeq, flows.size());
                    output.enqueue();
                }
                return result;
            }
            // 强对标：清算即使没有真实回执，sendSettleAckSeq 也必须与输入 linkSeq 同号推进。
            nextSettleAckSeq(linkSeq);
            // 对手方 ORDER/SETTLE WAL 的持久化确认交给 committer，不在 accountLock 内等待。
            DurabilityGate gate = durabilityGate(ModuleId.ORDER, LinkType.SETTLE.id(), linkSeq);
            AccountOperationResult result = new AccountOperationResult(
                    List.of(AccountOffsetSeq.aeron(opSeq, linkSeq)), flows, Map.of());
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

    /**
     * 执行一条 admin 充值 / 提现命令（Aeron，admin 已分配 linkSeq）。
     *
     * <p>与冻结 / 清算同一套语义：accountLock 内先按 linkSeq 去重并推进
     * {@code recvDepositSeq}，再分配 {@code opSeq}、写 APPLY_ORDER journal、执行命令；
     * 非回放路径再把 {@code sendDepositResultSeq} 与输入 linkSeq 对齐（settle-ack 模式，
     * 没有真实回执消息）。输出只有资金流水与 seq-info，没有 Kafka 输入 offset。
     */
    @Override
    public AccountOperationResult executeDepositCommands(
            AeronDepositCommandsBatch batch, BatchOutput output) {
        if (batch == null || batch.msgList().isEmpty()) {
            return AccountOperationResult.empty();
        }
        accountLock.lock();
        try {
            if (fatalState.isFatal()) {
                throw new IllegalStateException("[" + getClass().getSimpleName()
                        + "] engine is fatal; refusing deposit batch");
            }
            long linkSeq = batch.linkSeq();
            long appliedLinkSeq = seqWatermarks.recvDepositSeq();
            if (linkSeq <= appliedLinkSeq) {
                log.warn("duplicate aeron deposit batch ignored: linkSeq={}, appliedLinkSeq={}",
                        linkSeq, appliedLinkSeq);
                return AccountOperationResult.empty();
            }
            if (linkSeq > appliedLinkSeq + 1) {
                log.warn("aeron deposit link gap: expected linkSeq={}, actual={}",
                        appliedLinkSeq + 1, linkSeq);
            }
            seqWatermarks.observeRecvDepositSeq(linkSeq);
            long opSeq = seqWatermarks.nextOpSeq();
            publishApplyOrder(opSeq, ModuleId.ADMIN, LinkType.DEPOSIT, linkSeq, output);

            List<FundsFlowEvent> flows = new ArrayList<>(batch.msgList().size());
            for (FundsCommand command : batch.msgList()) {
                if (command == null) {
                    continue;
                }
                AccountApplyResult applied = accountService.apply(command);
                if (!applied.success()) {
                    log.warn("aeron deposit rejected: opSeq={}, linkSeq={}, reason={}",
                            opSeq, linkSeq, applied.reason());
                    continue;
                }
                flows.add(applied.flowEvent());
            }
            AccountOperationResult result = new AccountOperationResult(
                    List.of(AccountOffsetSeq.aeron(opSeq, linkSeq)), flows, Map.of());
            bufferOutputs(output, result);
            if (!output.live()) {
                // 序列号回放：只更新账户状态、seq 与 journal，不做持久化核对。
                // replay 模式仍把充提流水 / offset-seq / seq-info 交给 committer 投递。
                if (output.replay()) {
                    seqInfoPublisher.bufferManifest(output, opSeq, flows.size());
                    output.enqueue();
                }
                return result;
            }
            // 强对标：充提没有真实回执，sendDepositResultSeq 必须与输入 linkSeq 同号推进。
            nextDepositResultSeq(linkSeq);
            seqInfoPublisher.bufferManifest(output, opSeq, flows.size());
            DurabilityGate gate = durabilityGate(ModuleId.ADMIN, LinkType.DEPOSIT.id(), linkSeq);
            output.durabilityGate(gate);
            output.enqueue();
            return result;
        } catch (RuntimeException e) {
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
        if (!context.output().live()) {
            // 回放 / discard 路径不走并行 apply，这里只作为防御：不分配序号、不发 Aeron。
            return;
        }
        DurabilityGate gate = durabilityGate(ModuleId.ORDER, LinkType.FREEZE.id(), batch.linkSeq());
        flowPublisher.bufferFlows(context.output(), batch.symbol(), flows);
        offsetSeqPublisher.bufferOffsets(context.output(),
                List.of(AccountOffsetSeq.aeron(context.opSeq(), batch.linkSeq())));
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
        AccountOperationResult result = new AccountOperationResult(
                List.of(AccountOffsetSeq.aeron(context.opSeq(), batch.linkSeq())),
                flows, Map.of());
        bufferOutputs(context.output(), batch.symbol(), result);
        seqInfoPublisher.bufferManifest(context.output(), context.opSeq(), flows.size());
        DurabilityGate gate = durabilityGate(ModuleId.ORDER, LinkType.SETTLE.id(), batch.linkSeq());
        context.output().durabilityGate(gate);
        context.output().enqueue();
    }

    private DurabilityGate durabilityGate(ModuleId module, int linkType, long linkSeq) {
        return new DurabilityGate(module, linkType, linkSeq);
    }

    /**
     * 在 {@link #accountLock} 内、apply 之前把「account opSeq → 输入链路」写入 WAL。
     *
     * <p>FREEZE 和 SETTLE 在 WAL 里的物理顺序由委托侧两个发送线程 / 两个 publication
     * 决定，和账户实际执行顺序无关；只有把 dispatch 时分配的 opSeq 持久化下来，重放
     * 才能按原始执行顺序应用（否则「先 settle 释放余额、后 freeze 成功」会变成
     * 「先 freeze 失败」）。回放路径使用 discard，不重复写记录。
     */
    @Override
    public void persistDerivedFreezeAck(long opSeq, AeronFreezeCommandsBatch batch,
                                        AccountOperationResult result) {
        List<OrderFreezeResultEvent> results =
                result == null || result.freezeResults().isEmpty()
                        ? List.of()
                        : result.freezeResults().values().iterator().next();
        PendingOffer offer = freezeAckPublisher.preparePublish(opSeq, batch.linkSeq(),
                batch.kafkaTopicId(), batch.kafkaPartition(), batch.kafkaOffset(),
                batch.symbol(), results);
        // 只写 WAL；2003 由队列同步按 WAL 缺口统一补发，避免同一条回执两条路径。
        freezeAckPublisher.offerSeqFrame(offer.seqFrame(), opSeq);
    }

    private void publishApplyOrder(long opSeq, ModuleId inputModule, LinkType inputLinkType,
                                   long inputLinkSeq, BatchOutput output) {
        if (!output.live()) {
            // 回放重建的就是已有 journal 的输入，不能再追加一条 APPLY_ORDER。
            return;
        }
        freezeAckPublisher.publishApplyOrder(opSeq, inputModule, inputLinkType.id(),
                inputLinkSeq);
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
     * 在 accountLock 内把本批账户资金流水缓冲到 {@link BatchOutput}。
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

    private static OrderFreezeResultEvent freezeResult(FundsCommand command,
                                                       boolean success, String reason) {
        return new OrderFreezeResultEvent(
                command.requestId(),
                command.refId(),
                success,
                reason);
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
        requireQueueEnabled("freeze-ack");
        long expected = seqWatermarks.sendFreezeAckSeq() + 1;
        if (inputLinkSeq != expected) {
            throw new IllegalStateException("freeze ack linkSeq mismatch: input=" + inputLinkSeq
                    + ", expected=" + expected + ", sendFreezeAckSeq="
                    + seqWatermarks.sendFreezeAckSeq());
        }
        return seqWatermarks.nextSendFreezeAckSeq();
    }

    /**
     * 产出前检查队列开关：关闭时不得分配 send* 链路序号 / 发出 2003 回执。
     *
     * <p>只在 {@link BatchOutput#live()} 的正常路径调用；回放通过 {@code replay} /
     * {@code discard} 分支直接执行状态机，不经过队列，也不产出 Aeron。
     */
    private void requireQueueEnabled(String queue) {
        if (!queueGate.isReady()) {
            throw new IllegalStateException("account " + queue
                    + " queue is closed; refusing to produce link message");
        }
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

    /**
     * 强对标校验：充提结果即使不发送真实回执，sendDepositResultSeq 也必须与输入
     * linkSeq 同号推进（recvDepositSeq N ↔ sendDepositResultSeq N）。
     */
    private long nextDepositResultSeq(long inputLinkSeq) {
        long expected = seqWatermarks.sendDepositResultSeq() + 1;
        if (inputLinkSeq != expected) {
            throw new IllegalStateException("deposit result linkSeq mismatch: input="
                    + inputLinkSeq + ", expected=" + expected + ", sendDepositResultSeq="
                    + seqWatermarks.sendDepositResultSeq());
        }
        return seqWatermarks.nextSendDepositResultSeq();
    }

    // ------------------------------------------------------------------
    // 队列开关 / 队列同步（供序列号模块调用）
    // ------------------------------------------------------------------

    @Override
    public boolean queueEnabled() {
        return queueGate.isReady();
    }

    @Override
    public void setQueueEnabled(boolean enabled) {
        queueGate.setReady(enabled);
    }

    @Override
    public int clearQueueMessages() {
        return queueGate.clearQueuedMessages();
    }

    @Override
    public void republishFreezeAckFrames(List<WalRecord> records) {
        if (records == null || records.isEmpty()) {
            return;
        }
        if (queueGate.isReady()) {
            throw new IllegalStateException("account queue must be closed before republishing "
                    + "FREEZE_ACK frames");
        }
        for (WalRecord record : records) {
            if (record.module() != ModuleId.ACCOUNT.id()
                    || record.linkType() != LinkType.FREEZE_ACK.id()) {
                throw new IllegalArgumentException("not an ACCOUNT/FREEZE_ACK WAL record: "
                        + "module=" + record.module() + ", linkType=" + record.linkType()
                        + ", linkSeq=" + record.linkSeq());
            }
            // 使用 WAL 原始 payload 还原 2003 帧，不重新编码、不分配新 linkSeq。
            freezeAckPublisher.offerAckFrame(QueueFrameCodec.encode(record), record.opSeq());
        }
    }

}
