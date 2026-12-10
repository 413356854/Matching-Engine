package com.me.recovery;

import com.me.account.recovery.AccountWalReplay;
import com.me.kafka.OrderInputOffsets;
import com.me.order.recovery.OrderInputOffsetRecovery;
import com.me.order.recovery.OrderWalReplay;
import com.me.seq.protocol.ModuleId;
import com.me.seq.service.SeqQueueService;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnExpression;
import org.springframework.context.SmartLifecycle;
import org.springframework.stereotype.Component;

/**
 * 快照切点之后的序列号 WAL 回放（phase 70）的瘦协调器：WAL 是重启恢复的唯一输入源。
 *
 * <p>快照恢复（phase 10）把内存与序列号恢复到 {@code accountSeq / orderSeq}，并由
 * 各模块写入自己的回放基线；本服务按以下顺序驱动两个模块各自的回放组件：
 * <ol>
 *   <li><b>账户段</b>：{@link AccountWalReplay} 读取账户自己的基线，从
 *       {@code accountSeq + 1} 开始回放 APPLY_ORDER journal（参数块到发送方链路
 *       文件读取）。完成后注销 account 标记，但队列仍保持关闭。</li>
 *   <li><b>委托段</b>：{@link OrderWalReplay} 读取委托自己的基线，从
 *       {@code orderSeq + 1} 开始回放 Kafka 输入与冻结回执。必须晚于账户段：
 *       账户回放可能为崩溃窗口补写 FREEZE_ACK WAL，委托段读取回执参数时要能看到。</li>
 * </ol>
 *
 * <p><b>只回放 WAL 主段</b>：发送方 WAL 里有、但接收方还没消费的队列消息，统一由
 * {@link SeqQueueService} 的队列缺口回补（step 6）按
 * {@code sendFreezeSeq - recvFreezeSeq} / {@code sendFreezeAckSeq - recvFreezeAckSeq} /
 * {@code sendSettleSeq - recvSettleSeq} 缺口回补到 Aeron 队列，再由在线链路消费。
 *
 * <p><b>输出</b>：回放使用 {@code BatchOutput.replay} 捕获模式——Aeron 账单 / 回执 /
 * 链路序号分配全部抑制，但 Kafka 输出（资金流水、撮合对、委托历史、offset-seq、
 * seq-info）照常进入模块 committer，并按 at-least-once 全部投递：已经归档过的输出
 * 会重复投递，由 QuestDB 下游按主键 / 业务键去重。输出链路水位按每条 WAL 记录头里的
 * linkSeq / 输入 linkSeq 推进（{@code observe*}，只增不减）；快照之后没有记录时
 * 计数器保持快照值。
 *
 * <p><b>队列门闩</b>：回放前后由 {@link SeqQueueService} 关闭 account / order 的
 * freeze / freeze-ack / settle 三条 Aeron 队列；回放本身不经过队列。account 段完成
 * 后注销 account 标记，order 段（含 offset 应用）完成后注销 order 标记，由最后一个
 * 标记触发缺口回补并打开就绪开关。
 *
 * <p>phase=70：晚于 media driver / 水位客户端 / 快照恢复（10、55、56），早于 Kafka
 * 消费者（100）。回放失败直接阻止启动。
 */
@Component
@ConditionalOnExpression("${app.kafka.enabled:true} and ${app.seq-receiver.replay-on-start:true}")
public final class SeqModuleReplayService implements SmartLifecycle {

    private static final Logger log = LoggerFactory.getLogger(SeqModuleReplayService.class);

    private final SeqQueueService seqQueueService;
    /** 恢复 order-commands / order-cancels consumer 起点的 offset-seq 基线 + gap。 */
    private final OrderInputOffsetRecovery orderInputOffsetRecovery;
    private final AccountWalReplay accountWalReplay;
    private final OrderWalReplay orderWalReplay;

    private volatile boolean running;

    public SeqModuleReplayService(
            SeqQueueService seqQueueService,
            OrderInputOffsetRecovery orderInputOffsetRecovery,
            AccountWalReplay accountWalReplay,
            OrderWalReplay orderWalReplay) {
        this.seqQueueService = seqQueueService;
        this.orderInputOffsetRecovery = orderInputOffsetRecovery;
        this.accountWalReplay = accountWalReplay;
        this.orderWalReplay = orderWalReplay;
    }

    @Override
    public void start() {
        if (running) {
            return;
        }
        try {
            // WAL 回放不经过 Aeron 队列：先关闭 account / order 的三条队列开关并清空
            // 崩溃前残留消息（可重复调用；SnapshotRecoveryService 在 phase 10 已调用过一次）。
            seqQueueService.clearQueues();
            replay();
            running = true;
        } catch (RuntimeException e) {
            log.error("sequence-module replay failed", e);
            throw new IllegalStateException("sequence-module replay failed", e);
        }
    }

    private void replay() {
        // offset-seq 基线 + gap：必须在 WAL replay 之前读，最终起点在 replay 后设置。
        OrderInputOffsets inputOffsets = orderInputOffsetRecovery.loadBaseline();

        // 1) 账户主段：账户模块读取自己的回放基线，只回放 APPLY_ORDER journal
        //   （快照 opSeq + 1 起，逐 +1）。队列里已发但未写 journal 的输入不在本段
        //    处理，由队列缺口回补。
        accountWalReplay.replay();
        // 账户段回放完成：只注销 account 标记；order 标记仍在，真正的队列同步
        //（缺口回补 + 打开开关）由最后一个完成的模块触发。
        seqQueueService.synchronizeQueues(ModuleId.ACCOUNT);

        // 2) 委托主段：委托模块读取自己的回放基线，只回放 order WAL 记录
        //   （Kafka 输入 + 已记录的冻结回执）。回执参数从账户 FREEZE_ACK 链路文件
        //    读取；未记录的回执由队列缺口回补。
        orderWalReplay.replay(inputOffsets);

        // 委托段（含全部链路水位推进）完成：把最终 per-partition 起点 SET 到两个
        // order consumer group；必须在 consumer 启动前完成，且允许下调。
        orderInputOffsetRecovery.applyOffsets(inputOffsets);
        // 最后注销 order 标记，触发队列同步。
        seqQueueService.synchronizeQueues(ModuleId.ORDER);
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
        return 70;
    }
}
