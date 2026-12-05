package com.me.seq.service.impl;

import com.me.account.service.AccountOperationService;
import com.me.account.service.AccountSeqWatermarks;
import com.me.aeron.SeqWatermarkClient;
import com.me.order.service.OrderOperationService;
import com.me.order.service.OrderSeqWatermarks;
import com.me.seq.protocol.LinkType;
import com.me.seq.protocol.ModuleId;
import com.me.seq.protocol.WalRecord;
import com.me.seq.protocol.WalRecordCodec;
import com.me.seq.service.SeqQueueService;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import java.util.function.Consumer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.SmartLifecycle;
import org.springframework.stereotype.Service;

/**
 * 序列号模块队列同步实现：关闭 / 清空三条 Aeron 队列 → 按 WAL 补缺口 → 打开就绪开关。
 *
 * <p>水位口径（发送侧为最后已分配的 linkSeq，接收侧为最后已应用 / 已连续完成的 linkSeq）：
 * <ul>
 *   <li>freeze：{@code order.sendFreezeSeq - account.recvFreezeSeq}；</li>
 *   <li>freeze-ack：{@code account.sendFreezeAckSeq - order.recvFreezeAckSeq}；</li>
 *   <li>settle：{@code order.sendSettleSeq - account.recvSettleSeq}。</li>
 * </ul>
 * 差值按「下一个发送号 {@code send + 1} 与最后接收号 {@code recv}」理解：只要
 * {@code send > recv}（等价于 {@code (send + 1) - recv > 1}）就存在缺口，
 * 补 {@code (recv, send]} 区间的原始 WAL 帧；{@code send == recv} 表示两端已对齐。
 *
 * <h2>模块标记</h2>
 * <p>{@link #clearQueues()} 为 account / order 各打一个标记，
 * {@link #synchronizeQueues(ModuleId)} 由各模块回放完成后调用；只有最后一个标记被移除时
 * 才真正执行同步任务，避免先回放完的模块提前打开队列。
 *
 * <h2>生命周期</h2>
 * <p>phase=75：晚于序列号 WAL 回放（70）、早于 Kafka consumer（100）。如果回放服务
 * 没有运行（例如 {@code replay-on-start=false}），这里兜底执行一次同步并打开开关，
 * 保证业务不会因为默认关闭的队列开关而永久停摆。
 */
@Service
public final class SeqQueueServiceImpl implements SeqQueueService, SmartLifecycle {

    private static final Logger log = LoggerFactory.getLogger(SeqQueueServiceImpl.class);

    private static final int READ_MAX_BYTES = 256 * 1024;
    private static final int READ_MAX_RECORDS = 1_000;

    private final AccountOperationService accountOperationService;
    private final OrderOperationService orderOperationService;
    private final AccountSeqWatermarks accountSeqWatermarks;
    private final OrderSeqWatermarks orderSeqWatermarks;
    private final SeqWatermarkClient seqClient;

    /** 等待回放完成的模块；由 clearQueues 写入、synchronizeQueues(module) 移除。 */
    private final Set<ModuleId> pendingModules = new LinkedHashSet<>();

    /** true = 已进入“队列关闭、等待同步”状态；避免没有 clear 的 sync 误触发。 */
    private boolean clearing;

    /** 本次启动是否已完成一次同步任务。 */
    private boolean queuesSynchronized;

    private volatile boolean running;

    public SeqQueueServiceImpl(
            AccountOperationService accountOperationService,
            OrderOperationService orderOperationService,
            AccountSeqWatermarks accountSeqWatermarks,
            OrderSeqWatermarks orderSeqWatermarks,
            SeqWatermarkClient seqClient) {
        this.accountOperationService = accountOperationService;
        this.orderOperationService = orderOperationService;
        this.accountSeqWatermarks = accountSeqWatermarks;
        this.orderSeqWatermarks = orderSeqWatermarks;
        this.seqClient = seqClient;
    }

    // ------------------------------------------------------------------
    // 清除队列
    // ------------------------------------------------------------------

    @Override
    public synchronized void clearQueues() {
        // 先关闭两个模块的开关，再清消息：关闭期间生产者不会继续写队列。
        accountOperationService.setQueueEnabled(false);
        orderOperationService.setQueueEnabled(false);
        pendingModules.clear();
        pendingModules.add(ModuleId.ACCOUNT);
        pendingModules.add(ModuleId.ORDER);
        clearing = true;
        queuesSynchronized = false;

        int accountDiscarded = accountOperationService.clearQueueMessages();
        int orderDiscarded = orderOperationService.clearQueueMessages();
        log.info("seq queue sync: queues closed and cleared before replay: "
                        + "accountDiscarded={}, orderDiscarded={}, pendingModules={}",
                accountDiscarded, orderDiscarded, pendingModules);
    }

    @Override
    public synchronized void clearQueues(ModuleId module) {
        if (module == null) {
            throw new IllegalArgumentException("module must not be null");
        }
        switch (module) {
            case ACCOUNT -> {
                accountOperationService.setQueueEnabled(false);
                pendingModules.add(ModuleId.ACCOUNT);
                int discarded = accountOperationService.clearQueueMessages();
                log.info("seq queue sync: account queues closed and cleared: discarded={}",
                        discarded);
            }
            case ORDER -> {
                orderOperationService.setQueueEnabled(false);
                pendingModules.add(ModuleId.ORDER);
                int discarded = orderOperationService.clearQueueMessages();
                log.info("seq queue sync: order queues closed and cleared: discarded={}",
                        discarded);
            }
            default -> throw new IllegalArgumentException(
                    "queue sync only supports ORDER / ACCOUNT, actual=" + module);
        }
        clearing = true;
        queuesSynchronized = false;
    }

    // ------------------------------------------------------------------
    // 同步队列
    // ------------------------------------------------------------------

    @Override
    public synchronized void synchronizeQueues(ModuleId module) {
        if (module == null) {
            throw new IllegalArgumentException("module must not be null");
        }
        boolean removed = pendingModules.remove(module);
        if (!removed) {
            log.warn("seq queue sync: module {} finished replay but had no pending marker; "
                    + "pendingModules={}", module, pendingModules);
        }
        if (!pendingModules.isEmpty()) {
            log.info("seq queue sync: module {} finished replay; waiting for {}", module,
                    pendingModules);
            return;
        }
        if (!clearing) {
            log.info("seq queue sync: no clear cycle is active; ignoring completion of {}",
                    module);
            return;
        }
        runSynchronization();
    }

    @Override
    public synchronized void synchronizeQueues() {
        pendingModules.clear();
        runSynchronization();
    }

    @Override
    public synchronized boolean synchronizedQueues() {
        return queuesSynchronized;
    }

    /**
     * 缺口回补 + 打开就绪开关。调用方已持有本对象锁。
     *
     * <p>顺序固定为：关闭开关（幂等）→ 冻结 / 清算 / 回执依次回补 → 打开两个模块开关。
     * 回补期间下游 poller 不消费，新写入的帧会留在 Aeron 队列里，开关打开后按 linkSeq
     * 顺序消费。
     */
    private void runSynchronization() {
        if (queuesSynchronized) {
            return;
        }
        accountOperationService.setQueueEnabled(false);
        orderOperationService.setQueueEnabled(false);

        int freezeCount = backfill(ModuleId.ORDER, LinkType.FREEZE, "freeze",
                accountSeqWatermarks.recvFreezeSeq(), orderSeqWatermarks.sendFreezeSeq(),
                orderOperationService::republishFreezeFrames);
        int settleCount = backfill(ModuleId.ORDER, LinkType.SETTLE, "settle",
                accountSeqWatermarks.recvSettleSeq(), orderSeqWatermarks.sendSettleSeq(),
                orderOperationService::republishSettleFrames);
        int ackCount = backfill(ModuleId.ACCOUNT, LinkType.FREEZE_ACK, "freeze-ack",
                orderSeqWatermarks.recvFreezeAckSeq(), accountSeqWatermarks.sendFreezeAckSeq(),
                accountOperationService::republishFreezeAckFrames);

        // 缺口帧已写入 Aeron；最后统一打开两个模块的就绪开关，poller 恢复消费。
        accountOperationService.setQueueEnabled(true);
        orderOperationService.setQueueEnabled(true);
        queuesSynchronized = true;
        clearing = false;
        log.info("seq queue sync completed: backfilled freeze={}, settle={}, freezeAck={}; "
                        + "account/order queues opened",
                freezeCount, settleCount, ackCount);
    }

    /**
     * 补齐一条链路的缺口：{@code recv < send} 时按 linkSeq 升序读取 WAL 并交给产出方
     * service 重发；{@code recv == send} 无缺口；{@code recv > send} 说明两端水位来自
     * 不同轮次数据，直接失败。
     *
     * @return 重发的帧数
     */
    private int backfill(ModuleId sender, LinkType linkType, String queue,
                         long recvLinkSeq, long sendLinkSeq,
                         Consumer<List<WalRecord>> publisher) {
        long gap = sendLinkSeq - recvLinkSeq;
        if (gap < 0) {
            throw new IllegalStateException("seq queue " + queue
                    + " watermarks are inconsistent: sender=" + sendLinkSeq
                    + ", receiver=" + recvLinkSeq + " (sender WAL is behind the receiver)");
        }
        if (gap == 0) {
            log.debug("seq queue {} is aligned: linkSeq={}", queue, sendLinkSeq);
            return 0;
        }
        long from = recvLinkSeq + 1;
        List<WalRecord> records = readGap(sender, linkType, queue, from, sendLinkSeq);
        publisher.accept(records);
        log.info("seq queue {} backfill: sender={}, linkSeq={}..{}, count={}",
                queue, sender, from, sendLinkSeq, records.size());
        return records.size();
    }

    /**
     * 从发送方 WAL 读取 {@code [from, to]} 的链路记录，并校验模块 / 链路类型 / linkSeq
     * 连续。缺号说明 WAL 不完整，直接阻止启动。
     */
    private List<WalRecord> readGap(ModuleId module, LinkType linkType, String queue,
                                    long from, long to) {
        List<byte[]> raw = seqClient.readLinkRange(module, linkType, from, to,
                READ_MAX_BYTES, READ_MAX_RECORDS);
        List<WalRecord> records = new ArrayList<>(raw.size());
        long expected = from;
        for (byte[] bytes : raw) {
            WalRecord record = WalRecordCodec.decode(bytes);
            if (record.module() != module.id() || record.linkType() != linkType.id()) {
                throw new IllegalStateException("seq queue " + queue
                        + " backfill read unexpected record: expected " + module + "/"
                        + linkType + ", actual module=" + record.module()
                        + ", linkType=" + record.linkType());
            }
            if (record.linkSeq() != expected) {
                throw new IllegalStateException("seq queue " + queue
                        + " backfill linkSeq gap: expected=" + expected
                        + ", actual=" + record.linkSeq());
            }
            if (!record.hasAeronOutputs()) {
                throw new IllegalStateException("seq queue " + queue
                        + " backfill record has no aeron output: linkSeq=" + record.linkSeq());
            }
            records.add(record);
            expected++;
        }
        if (expected != to + 1) {
            throw new IllegalStateException("seq queue " + queue + " backfill incomplete: "
                    + "read " + records.size() + " records for linkSeq " + from + ".." + to);
        }
        return records;
    }

    // ------------------------------------------------------------------
    // 生命周期：回放服务未运行时兜底打开开关
    // ------------------------------------------------------------------

    @Override
    public void start() {
        if (running) {
            return;
        }
        running = true;
        if (!queuesSynchronized) {
            log.info("seq queue sync: no replay completion observed before phase {}; "
                    + "synchronizing queues now", getPhase());
            synchronizeQueues();
        }
    }

    @Override
    public void stop() {
        running = false;
    }

    @Override
    public boolean isRunning() {
        return running;
    }

    @Override
    public int getPhase() {
        // 晚于 SeqModuleReplayService(70)，早于 KafkaConsumerManager(100)。
        return 75;
    }
}
