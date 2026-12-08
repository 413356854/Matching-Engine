package com.me.account.mq.aeron;

import com.me.account.dto.AeronDepositCommandsBatch;
import com.me.account.dto.AeronFreezeCommandsBatch;
import com.me.account.dto.AeronSettlementBatch;
import com.me.account.service.AccountOperationService;
import com.me.aeron.AeronCodec;
import com.me.aeron.AeronIdleStrategies;
import com.me.aeron.AeronMediaDriver;
import com.me.aeron.AeronProperties;
import com.me.kafka.BatchOutput;
import com.me.kafka.FatalState;
import com.me.kafka.ModuleCommitPipeline;
import com.me.metrics.QueueBacklogStats;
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
 * 账户模块的主链账单消费者：单线程同时订阅冻结（2002）、清算（2004）与 admin 充提
 * （2009）三条 stream。
 *
 * <p>冻结与清算最终都要在 {@code accountLock} 内串行执行；原先两个独立 poller 会在这把
 * 公平锁上互相等待（一方持锁时另一方只能停在自己的 onFragment 里），队列等待时间长且
 * 线程切换多。合并后由同一个线程轮流 poll 两条 stream：
 * <ul>
 *   <li>同一条 stream 内仍按到达顺序逐条处理，linkSeq 顺序不变；</li>
 *   <li>跨 stream 不要求全局顺序：清算只会在对应冻结已应用并回 ack 后才产生，因果已经
 *       由委托链路保证；</li>
 *   <li>accountLock 仍保留（充值入口、快照等也会持有），但主链内部不再有第二个竞争者。</li>
 * </ul>
 *
 * <p>每次循环先 poll 冻结再 poll 清算，避免先到的清算批次把上游冻结饿死；两边每次最多
 * 取 {@code FRAGMENT_LIMIT} 个 fragment，空闲时统一走 idle 策略。
 *
 * <p>phase=60：晚于 media driver（55）和模块提交管线（50），早于 Kafka 消费者（100）。
 */
@Component
@ConditionalOnProperty(name = "app.kafka.enabled", havingValue = "true", matchIfMissing = true)
public final class AccountAeronPoller implements SmartLifecycle {

    private static final Logger log = LoggerFactory.getLogger(AccountAeronPoller.class);

    private static final int FRAGMENT_LIMIT = 8;
    private static final long STOP_TIMEOUT_SECONDS = 5;

    private final AeronMediaDriver mediaDriver;
    private final AeronProperties properties;
    private final AeronCodec codec;
    private final AccountOperationService operationService;
    private final ModuleCommitPipeline commitPipeline;
    private final AccountQueueGate queueGate;
    private final QueueBacklogStats queues;
    private final FatalState fatalState;

    private volatile Subscription freezeSubscription;
    private volatile Subscription settleSubscription;
    private volatile Subscription depositSubscription;
    private volatile Thread pollerThread;
    private volatile boolean running;

    public AccountAeronPoller(
            AeronMediaDriver mediaDriver,
            AeronProperties properties,
            AeronCodec codec,
            AccountOperationService operationService,
            @Qualifier("accountCommitPipeline") ModuleCommitPipeline commitPipeline,
            AccountQueueGate queueGate,
            QueueBacklogStats queues,
            FatalState fatalState) {
        this.mediaDriver = mediaDriver;
        this.properties = properties;
        this.codec = codec;
        this.operationService = operationService;
        this.commitPipeline = commitPipeline;
        this.queueGate = queueGate;
        this.queues = queues;
        this.fatalState = fatalState;
    }

    @Override
    public void start() {
        if (running) {
            return;
        }
        Subscription freeze = mediaDriver.aeron().addSubscription(
                properties.channel(), properties.freezeStreamId());
        Subscription settle = mediaDriver.aeron().addSubscription(
                properties.channel(), properties.settleStreamId());
        Subscription deposit = mediaDriver.aeron().addSubscription(
                properties.channel(), properties.depositStreamId());
        freezeSubscription = freeze;
        settleSubscription = settle;
        depositSubscription = deposit;
        queueGate.bindFreeze(freeze);
        queueGate.bindSettle(settle);
        queues.registerSubscription(QueueBacklogStats.AERON_FREEZE, freeze);
        queues.registerSubscription(QueueBacklogStats.AERON_SETTLE, settle);
        queues.registerSubscription(QueueBacklogStats.AERON_DEPOSIT, deposit);
        running = true;
        Thread thread = new Thread(this::pollLoop, "aeron-account-poller");
        thread.setDaemon(true);
        pollerThread = thread;
        thread.start();
        log.debug("account aeron poller started: channel={}, freezeStreamId={}, "
                        + "settleStreamId={}, depositStreamId={}",
                properties.channel(), properties.freezeStreamId(),
                properties.settleStreamId(), properties.depositStreamId());
    }

    private void pollLoop() {
        Subscription deposit = depositSubscription;
        FragmentAssembler freezeAssembler = new FragmentAssembler(this::onFreezeFragment);
        FragmentAssembler settleAssembler = new FragmentAssembler(this::onSettleFragment);
        FragmentAssembler depositAssembler = new FragmentAssembler(this::onDepositFragment);
        IdleStrategy idleStrategy = AeronIdleStrategies.create(properties);
        while (running) {
            try {
                // 队列开关关闭时 pollFreeze/pollSettle 直接返回 0，不消费任何存量消息；
                // 回放完成后由序列号模块统一打开开关。
                int work = queueGate.pollFreeze(freezeAssembler, FRAGMENT_LIMIT);
                if (!running) {
                    break;
                }
                work += queueGate.pollSettle(settleAssembler, FRAGMENT_LIMIT);
                work += deposit.poll(depositAssembler, FRAGMENT_LIMIT);
                if (fatalState.isFatal()) {
                    // 并行 apply 的 handler 已在 fatalState 标记失败；停止继续分发。
                    running = false;
                    break;
                }
                if (work > 0) {
                    idleStrategy.reset();
                } else {
                    idleStrategy.idle();
                }
            } catch (RuntimeException e) {
                if (running) {
                    log.error("account aeron poll failed", e);
                }
                idleStrategy.idle();
            }
        }
    }

    private void onFreezeFragment(DirectBuffer buffer, int offset, int length, Header header) {
        AeronFreezeCommandsBatch batch;
        try {
            batch = codec.decodeFreezeBatch(buffer, offset, length);
        } catch (RuntimeException e) {
            failUndecodable("freeze", length, e);
            return;
        }
        BatchOutput output = BatchOutput.captureAeron("account-aeron-freeze", commitPipeline);
        try {
            operationService.executeFreezeCommands(batch, output);
        } catch (RuntimeException e) {
            // service 已在账户全局锁内标记 fatal；停止本 poller，避免继续处理新账单。
            log.error("aeron freeze batch failed: linkSeq={}", batch.linkSeq(), e);
            running = false;
        }
    }

    private void onSettleFragment(DirectBuffer buffer, int offset, int length, Header header) {
        AeronSettlementBatch batch;
        try {
            batch = codec.decodeSettlementBatch(buffer, offset, length);
        } catch (RuntimeException e) {
            failUndecodable("settlement", length, e);
            return;
        }
        BatchOutput output = BatchOutput.captureAeron(
                "account-aeron-settlement", commitPipeline);
        try {
            // 串行模式在 service 内记录端到端；并行模式在批次完成/发出后记录。
            operationService.executeSettlements(batch, output);
        } catch (RuntimeException e) {
            // service 已在账户全局锁内标记 fatal；停止本 poller，避免继续处理新账单。
            log.error("aeron settlement batch failed: linkSeq={}", batch.linkSeq(), e);
            running = false;
        }
    }

    /**
     * 解码失败的 2002 / 2004 帧无法补投：静默丢弃会让该链路永久缺一个 linkSeq，
     * epilogue 再也凑不齐连续前缀，账户主链无 fatal 地停摆。直接进 fatal，
     * 重启后由队列同步从 WAL 回补该帧。
     */
    private void failUndecodable(String type, int length, RuntimeException error) {
        if (!running) {
            // 停机阶段 poll 到的残帧不再触发 fatal。
            return;
        }
        log.error("failed to decode aeron {} batch: length={}", type, length, error);
        running = false;
        fatalState.markFatal("account-aeron-poller", error);
    }

    private void onDepositFragment(DirectBuffer buffer, int offset, int length, Header header) {
        AeronDepositCommandsBatch batch;
        try {
            batch = codec.decodeDepositBatch(buffer, offset, length);
        } catch (RuntimeException e) {
            log.error("failed to decode aeron deposit batch: length={}", length, e);
            return;
        }
        BatchOutput output = BatchOutput.captureAeron(
                "account-aeron-deposit", commitPipeline);
        try {
            operationService.executeDepositCommands(batch, output);
        } catch (RuntimeException e) {
            log.error("aeron deposit batch failed: linkSeq={}", batch.linkSeq(), e);
            running = false;
        }
    }

    @Override
    public void stop() {
        if (!running) {
            return;
        }
        running = false;

        queueGate.unbind();
        Subscription freeze = freezeSubscription;
        Subscription settle = settleSubscription;
        Subscription deposit = depositSubscription;
        freezeSubscription = null;
        settleSubscription = null;
        depositSubscription = null;
        if (freeze != null) {
            CloseHelper.quietClose(freeze);
        }
        if (settle != null) {
            CloseHelper.quietClose(settle);
        }
        if (deposit != null) {
            CloseHelper.quietClose(deposit);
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
        log.debug("account aeron poller stopped");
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
