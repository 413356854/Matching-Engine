package com.me.recovery;

import com.me.account.dto.AccountOperationResult;
import com.me.account.dto.AeronDepositCommandsBatch;
import com.me.account.dto.AeronFreezeCommandsBatch;
import com.me.account.dto.AeronSettlementBatch;
import com.me.account.service.AccountOperationService;
import com.me.account.service.AccountSeqWatermarks;
import com.me.aeron.AeronCodec;
import com.me.aeron.SeqWatermarkClient;
import com.me.kafka.BatchOutput;
import com.me.kafka.KafkaClientFactory;
import com.me.kafka.KafkaClientProperties;
import com.me.kafka.ModuleCommitPipeline;
import com.me.kafka.OrderInputOffsets;
import com.me.kafka.TopicIds;
import com.me.order.service.OrderOperationService;
import com.me.order.service.OrderSeqWatermarks;
import com.me.seq.protocol.AeronWalOutput;
import com.me.seq.protocol.KafkaInputRef;
import com.me.seq.protocol.LinkType;
import com.me.seq.protocol.ModuleId;
import com.me.seq.protocol.PeerInputRef;
import com.me.seq.protocol.RecordType;
import com.me.seq.protocol.WalOutput;
import com.me.seq.protocol.WalRecord;
import com.me.seq.protocol.WalRecordCodec;
import com.me.seq.service.SeqQueueService;
import com.me.shared.event.AeronFreezeResultBatch;
import com.me.shared.order.OrderCancelBatch;
import com.me.shared.order.OrderCommandBatch;
import com.me.snapshot.SnapshotRecoveryProperties;
import com.me.snapshot.recovery.ReplayBaseline;
import com.me.snapshot.recovery.ReplayInputFetcher;
import com.me.snapshot.recovery.ReplayMapping;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.boot.autoconfigure.condition.ConditionalOnExpression;
import org.springframework.context.SmartLifecycle;
import org.springframework.stereotype.Component;

/**
 * 快照切点之后的序列号 WAL 回放：WAL 是重启恢复的唯一输入源。
 *
 * <p>快照恢复（phase 10）把内存与序列号恢复到 {@code accountSeq / orderSeq}；本服务
 * （phase 70）分别从 {@code accountSeq + 1}、{@code orderSeq + 1} 开始，按 opSeq
 * 逐一回放序列号模块里的 WAL 记录，直到 WAL 尾部：
 * <ul>
 *   <li><b>委托</b>：每个 order opSeq 对应一条输入记录。
 *       {@code KafkaInputRef} 取下单 / 撤单 Kafka 原记录重执行；{@code PeerInputRef}
 *       指向账户 FREEZE_ACK，按 linkType/linkSeq 到账户链路文件取回报文参数后重执行。</li>
 *   <li><b>账户</b>：APPLY_ORDER journal 记录 {@code (opSeq, 输入 linkType, linkSeq)}，
 *       自身没有回放参数；按 journal 的 opSeq 顺序，用输入 linkSeq 到发送方链路文件
 *       （order-freeze / order-settle / admin-deposit）读取参数块并重执行。</li>
 * </ul>
 *
 * <p><b>不从头全量加载</b>：读取起点是快照水位 + 1，而不是 0。没有快照（恢复关闭或
 * 允许空启动）时基线为 0，才需要从第一条 WAL 记录重建。
 *
 * <p><b>账户 opSeq 严格连续</b>：每个账户输入都会先写 APPLY_ORDER journal 再 apply，
 * 因此 journal 的 opSeq 必须从快照水位 + 1 开始逐 +1 出现；缺号说明 WAL 不完整，直接
 * 失败。委托每个 Kafka 输入 record 也都写一条 WAL（有账单写 FREEZE/SETTLE，全部被拒绝
 * 写无输出的 INPUT_APPLIED），正常同样连续；回放仍允许空洞以兼容旧 WAL。
 *
 * <p><b>只回放 WAL 主段</b>：本服务只处理快照 opSeq 之后已经落 WAL 的记录，不再做
 * “已读未记尾部补放” / “pending ack 补放” / “derived ack 应用”。发送方 WAL 里有、
 * 但接收方还没消费的队列消息，统一由 {@link SeqQueueService} 的 step 6 按
 * {@code sendFreezeSeq - recvFreezeSeq} / {@code sendFreezeAckSeq - recvFreezeAckSeq} /
 * {@code sendSettleSeq - recvSettleSeq} 缺口回补到 Aeron 队列，再由在线链路消费。
 * 这样回执重放产生的撮合 / 清算不会在回放模式下被丢弃，而是走正常的 live 级联。
 *
 * <p><b>输出</b>：回放使用 {@link BatchOutput#replay(String, ModuleCommitPipeline, long)}
 * 捕获模式——Aeron 账单 / 回执 / 链路序号分配全部抑制，但 Kafka 输出（资金流水、
 * 撮合对、委托历史、offset-seq、seq-info）照常进入模块 committer，并按 at-least-once
 * 全部投递：不按 {@code tb_offset_seq.op_seq} 丢弃已归档的包，已经归档过的输出会重复
 * 投递，由 QuestDB 下游按主键 / 业务键去重。
 * 输出链路水位不使用“回放后取 WAL 最大值”的后置恢复：快照水位就是基线，回放过程中按
 * 每条 WAL 记录头里的 linkSeq / 输入 linkSeq 推进（{@code observeSend*}，只增不减）；
 * 快照之后没有记录时计数器保持快照值。
 *
 * <p><b>队列门闩</b>：回放前后由 {@link com.me.seq.service.SeqQueueService} 关闭
 * account / order 的 freeze / freeze-ack / settle 三条 Aeron 队列；回放本身直接调用
 * service 的回放入口，不经过队列。account 段回放完成后先注销 account 标记，order 段
 * （含全部链路水位推进）完成后注销 order 标记，由最后一个标记触发缺口回补并打开就绪开关。
 *
 * <p>phase=70：晚于 media driver / 水位客户端 / 快照恢复（10、55、56），早于 Kafka
 * 消费者（100）。回放失败直接阻止启动。
 */
@Component
@ConditionalOnExpression("${app.kafka.enabled:true} and ${app.seq-receiver.replay-on-start:true}")
public final class SeqModuleReplayService implements SmartLifecycle {

    private static final Logger log = LoggerFactory.getLogger(SeqModuleReplayService.class);

    private static final int READ_MAX_BYTES = 256 * 1024;
    private static final int READ_MAX_RECORDS = 1_000;

    private final SeqWatermarkClient seqClient;
    private final OrderOperationService orderOperationService;
    private final AccountOperationService accountOperationService;
    private final OrderSeqWatermarks orderSeqWatermarks;
    private final AccountSeqWatermarks accountSeqWatermarks;
    private final AeronCodec codec;
    private final KafkaClientFactory clientFactory;
    private final KafkaClientProperties kafkaProperties;
    private final SnapshotRecoveryProperties recoveryProperties;
    private final ReplayBaseline baseline;
    private final SeqQueueService seqQueueService;
    /** 恢复 order-commands / order-cancels consumer 起点的 offset-seq 基线 + gap。 */
    private final OrderInputOffsetRecovery orderInputOffsetRecovery;
    /** 回放输出的投递管线：Kafka 记录按队列开关 + offset_seq 归档水位过滤后发送。 */
    private final ModuleCommitPipeline orderCommitPipeline;
    private final ModuleCommitPipeline accountCommitPipeline;
    private final String orderCommandTopic;
    private final String orderCancelTopic;
    private final int orderCommandTopicId;
    private final int orderCancelTopicId;

    private volatile boolean running;

    public SeqModuleReplayService(
            SeqWatermarkClient seqClient,
            OrderOperationService orderOperationService,
            AccountOperationService accountOperationService,
            OrderSeqWatermarks orderSeqWatermarks,
            AccountSeqWatermarks accountSeqWatermarks,
            AeronCodec codec,
            KafkaClientFactory clientFactory,
            KafkaClientProperties kafkaProperties,
            SnapshotRecoveryProperties recoveryProperties,
            ReplayBaseline baseline,
            SeqQueueService seqQueueService,
            OrderInputOffsetRecovery orderInputOffsetRecovery,
            @Qualifier("orderCommitPipeline") ModuleCommitPipeline orderCommitPipeline,
            @Qualifier("accountCommitPipeline") ModuleCommitPipeline accountCommitPipeline) {
        this.seqClient = seqClient;
        this.orderOperationService = orderOperationService;
        this.accountOperationService = accountOperationService;
        this.orderSeqWatermarks = orderSeqWatermarks;
        this.accountSeqWatermarks = accountSeqWatermarks;
        this.codec = codec;
        this.clientFactory = clientFactory;
        this.kafkaProperties = kafkaProperties;
        this.recoveryProperties = recoveryProperties;
        this.baseline = baseline;
        this.seqQueueService = seqQueueService;
        this.orderInputOffsetRecovery = orderInputOffsetRecovery;
        this.orderCommitPipeline = orderCommitPipeline;
        this.accountCommitPipeline = accountCommitPipeline;
        this.orderCommandTopic = topic("order-commands");
        this.orderCancelTopic = topic("order-cancels");
        this.orderCommandTopicId = TopicIds.topicId(orderCommandTopic);
        this.orderCancelTopicId = TopicIds.topicId(orderCancelTopic);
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
        // 账户每个输入都会写 APPLY_ORDER journal；快照 accountSeq 领先 WAL 最大值
        // 说明 WAL 被清空 / 换过目录，与快照不是同一轮数据，不能带着旧状态启动。
        // maxOpSeq 查询失败会直接抛异常，不会被误当成 WAL 为空 / 被 reset。
        if (baseline.accountSeq() > 0) {
            long walMax = seqClient.maxOpSeq(ModuleId.ACCOUNT);
            if (walMax < baseline.accountSeq()) {
                throw new IllegalStateException("snapshot accountSeq " + baseline.accountSeq()
                        + " is ahead of seq WAL maxOpSeq " + walMax
                        + "; the seq WAL was reset or belongs to another run");
            }
        }
        // offset-seq 基线 + gap：必须在 WAL replay 之前读，最终起点在 replay 后设置。
        OrderInputOffsets inputOffsets = orderInputOffsetRecovery.loadBaseline();
        long orderFrom = baseline.orderSeq() + 1;
        long accountFrom = baseline.accountSeq() + 1;
        List<WalRecord> orderRecords = readByOpSeq(ModuleId.ORDER, orderFrom);
        List<WalRecord> accountRecords = readByOpSeq(ModuleId.ACCOUNT, accountFrom);
        ReplayInputFetcher inputFetcher =
                new ReplayInputFetcher(clientFactory, kafkaProperties, recoveryProperties);
        try {
            // 1) 账户主段：只回放 APPLY_ORDER journal（快照 opSeq + 1 起，逐 +1）。
            //    队列里已发但未写 journal 的输入不在本段处理，由 step 6 的队列缺口回补。
            Map<InputLinkKey, byte[]> inputPayloads = loadAccountInputPayloads(accountRecords);
            replayAccount(accountRecords, inputPayloads);
            // 账户段回放完成：只注销 account 标记；order 标记仍在，真正的队列同步
            //（缺口回补 + 打开开关）由最后一个完成的模块触发。
            seqQueueService.synchronizeQueues(ModuleId.ACCOUNT);

            // 2) 委托主段：只回放 order WAL 记录（Kafka 输入 + 已记录的冻结回执）。
            //    回执参数从账户 FREEZE_ACK 链路文件读取；未记录的回执由 step 6 回补。
            long ackFrom = orderSeqWatermarks.recvFreezeAckSeq() + 1;
            Map<Long, byte[]> ackPayloads = loadFreezeAckPayloads(orderRecords);
            Set<Long> appliedAcks = new HashSet<>();
            replayOrder(orderRecords, ackPayloads, appliedAcks, inputFetcher, inputOffsets);
            // 接收水位只覆盖本段真正应用过的连续回执前缀；未应用的回执留给 step 6。
            orderSeqWatermarks.restoreRecvFreezeAckSeq(
                    contiguousAckPrefix(ackFrom, appliedAcks));

            // 委托段（含全部链路水位推进）完成：把最终 per-partition 起点 SET 到两个
            // order consumer group；必须在 consumer 启动前完成，且允许下调。
            orderInputOffsetRecovery.applyOffsets(inputOffsets);
            // 最后注销 order 标记，触发队列同步。
            seqQueueService.synchronizeQueues(ModuleId.ORDER);
        } finally {
            inputFetcher.close();
        }
    }

    // ------------------------------------------------------------------
    // 委托
    // ------------------------------------------------------------------

    /**
     * 按 order opSeq 升序回放。每个 opSeq 对应一条输入：
     * 下单 / 撤单的 Kafka 原记录，或账户冻结回执（参数来自账户链路文件）。
     */
    void replayOrder(List<WalRecord> records, Map<Long, byte[]> ackPayloads,
                     Set<Long> appliedAcks, ReplayInputFetcher inputFetcher) {
        replayOrder(records, ackPayloads, appliedAcks, inputFetcher, new OrderInputOffsets());
    }

    void replayOrder(List<WalRecord> records, Map<Long, byte[]> ackPayloads,
                     Set<Long> appliedAcks, ReplayInputFetcher inputFetcher,
                     OrderInputOffsets inputOffsets) {
        long previous = Long.MIN_VALUE;
        for (WalRecord record : records) {
            if (record.opSeq() <= previous) {
                throw new IllegalStateException("order WAL is not strictly ordered by opSeq: "
                        + "previous=" + previous + ", actual=" + record.opSeq());
            }
            previous = record.opSeq();
            long current = orderOperationService.currentSeq();
            if (record.opSeq() <= current) {
                throw new IllegalStateException("order replay opSeq " + record.opSeq()
                        + " is not after current orderSeq " + current);
            }
            // 让 service 在本次输入上重新分配出与原始运行相同的 orderSeq。
            orderOperationService.restoreSeq(record.opSeq() - 1);
            // 发送链路水位跟随 WAL 原始 linkSeq：回放不重新分配 freeze / settle 序号，
            // 但快照之后已经发出的账单必须把计数推进到记录头里的 linkSeq。
            advanceSendWatermark(record);

            if (record.inputRef() instanceof KafkaInputRef kafka) {
                replayOrderKafkaInput(kafka, record.opSeq(), inputFetcher, inputOffsets);
            } else if (record.inputRef() instanceof PeerInputRef peer) {
                replayOrderAck(peer, record.opSeq(), ackPayloads, appliedAcks);
            } else {
                throw new IllegalStateException("unsupported order replay inputRef: opSeq="
                        + record.opSeq() + ", inputRef=" + record.inputRef());
            }

            long applied = orderOperationService.currentSeq();
            if (applied != record.opSeq()) {
                throw new IllegalStateException("order replay allocated opSeq " + applied
                        + " but WAL expects " + record.opSeq());
            }
        }
    }

    /**
     * 委托发送链路水位：按 WAL 记录头推进。
     *
     * <p>回放不重新分配 freeze / settle 序号；但快照之后已发出的账单在 WAL 里带有原始
     * linkSeq，必须把内存计数器推进到该值，后续 live 分配才能从正确位置继续。
     * 同一 opSeq 区间的 linkSeq 可能因多 symbol 并发分配而乱序，{@code observe*} 取 max。
     */
    private void advanceSendWatermark(WalRecord record) {
        if (record.linkType() == LinkType.FREEZE.id()) {
            orderSeqWatermarks.observeSendFreezeSeq(record.linkSeq());
        } else if (record.linkType() == LinkType.SETTLE.id()) {
            orderSeqWatermarks.observeSendSettleSeq(record.linkSeq());
        }
    }

    private void replayOrderKafkaInput(KafkaInputRef ref, long opSeq,
                                       ReplayInputFetcher inputFetcher,
                                       OrderInputOffsets inputOffsets) {
        String topic;
        if (ref.topicId() == orderCommandTopicId) {
            topic = orderCommandTopic;
        } else if (ref.topicId() == orderCancelTopicId) {
            topic = orderCancelTopic;
        } else {
            throw new IllegalStateException("unsupported order Kafka input topicId: "
                    + ref.topicId());
        }
        // 本输入已按 WAL 重放，per-partition 起点至少推进到 offset + 1。
        inputOffsets.merge(topic, ref.partition(), ref.offset());
        List<ConsumerRecord<String, ?>> fetched = inputFetcher.fetch(topic,
                List.of(new ReplayMapping(topic, ref.partition(), ref.offset(), 0L)));
        if (fetched.size() != 1) {
            throw new IllegalStateException("failed to fetch order input: topic=" + topic
                    + ", partition=" + ref.partition() + ", offset=" + ref.offset());
        }
        BatchOutput output = BatchOutput.replay("seq-replay-order", orderCommitPipeline, opSeq);
        if (topic.equals(orderCommandTopic)) {
            orderOperationService.executeCommands(
                    cast(fetched, OrderCommandBatch.class), output);
        } else {
            orderOperationService.executeCancels(
                    cast(fetched, OrderCancelBatch.class), output);
        }
    }

    /**
     * 委托回执输入：WAL 记录只带 {@code PeerInputRef(ACCOUNT, FREEZE_ACK, linkSeq)}，
     * 回执报文参数从账户 FREEZE_ACK 链路文件按 linkSeq 取回。
     */
    private void replayOrderAck(PeerInputRef peer, long opSeq, Map<Long, byte[]> ackPayloads,
                                Set<Long> appliedAcks) {
        if (peer.fromModule() != ModuleId.ACCOUNT.id()
                || peer.fromLinkType() != LinkType.FREEZE_ACK.id()) {
            throw new IllegalStateException("unsupported order peer input: " + peer);
        }
        AeronFreezeResultBatch batch = resolveAck(peer.fromLinkSeq(), ackPayloads);
        // 并行回执 handler 的完成顺序不等于 linkSeq 顺序；ordered 版本不做水位检查 /
        // 推进，接收水位在全部回执重放后按连续前缀统一恢复。
        BatchOutput output = BatchOutput.replay("seq-replay-order", orderCommitPipeline, opSeq);
        orderOperationService.executeFreezeResultsOrdered(batch, output);
        appliedAcks.add(peer.fromLinkSeq());
    }

    /** 回执参数只取账户 WAL 中已持久化的记录；缺失说明 WAL 不完整，直接失败。 */
    private AeronFreezeResultBatch resolveAck(long linkSeq, Map<Long, byte[]> ackPayloads) {
        byte[] payload = ackPayloads.get(linkSeq);
        if (payload == null) {
            throw new IllegalStateException("missing FREEZE_ACK for linkSeq " + linkSeq
                    + ": not found in account WAL");
        }
        return codec.decodeFreezeResultBatch(payload);
    }

    /**
     * 连续接收水位：从快照 recv + 1 起，只统计本段真正应用过的回执；遇到第一个缺口
     * 停止。未应用的回执不推进水位，留给 step 6 的 ack 缺口回补。
     */
    private static long contiguousAckPrefix(long from, Set<Long> appliedAcks) {
        long next = from;
        while (appliedAcks.contains(next)) {
            next++;
        }
        return next - 1;
    }

    /**
     * 从账户链路文件批量读取委托 WAL 中引用到的 FREEZE_ACK 参数块。
     *
     * <p>区间只取委托 WAL 中 {@code PeerInputRef(FREEZE_ACK)} 的 linkSeq 最小/最大范围；
     * 没有引用时不读。未记录在委托 WAL 的回执不在这里补放，由 step 6 处理。
     */
    private Map<Long, byte[]> loadFreezeAckPayloads(List<WalRecord> orderRecords) {
        long min = Long.MAX_VALUE;
        long max = 0;
        for (WalRecord record : orderRecords) {
            if (record.inputRef() instanceof PeerInputRef peer
                    && peer.fromModule() == ModuleId.ACCOUNT.id()
                    && peer.fromLinkType() == LinkType.FREEZE_ACK.id()) {
                min = Math.min(min, peer.fromLinkSeq());
                max = Math.max(max, peer.fromLinkSeq());
            }
        }
        if (max < min) {
            return Map.of();
        }
        Map<Long, byte[]> payloads = new HashMap<>();
        List<byte[]> raw = seqClient.readLinkRange(ModuleId.ACCOUNT, LinkType.FREEZE_ACK,
                min, max, READ_MAX_BYTES, READ_MAX_RECORDS);
        for (byte[] bytes : raw) {
            WalRecord record = WalRecordCodec.decode(bytes);
            payloads.put(record.linkSeq(), aeronPayload(record));
        }
        return payloads;
    }

    // ------------------------------------------------------------------
    // 账户
    // ------------------------------------------------------------------

    /**
     * 按 account opSeq 严格逐 +1 回放 APPLY_ORDER journal。
     *
     * <p>同一 opSeq 在 WAL 里可能还有一条冻结回执输出记录；这里只取 journal 作为输入，
     * 回执输出已经由上面的委托回放消费。
     */
    private void replayAccount(List<WalRecord> records,
                               Map<InputLinkKey, byte[]> inputPayloads) {
        // 已有 FREEZE_ACK WAL 对应的输入 linkSeq。没有记录说明崩溃前回执未落盘；
        // 回放应用该冻结后要按重算结果补写一条回执，否则队列同步会按「已发未落盘」
        // 的发送水位找不到缺口帧。
        Set<Long> durableFreezeAcks = new HashSet<>();
        for (WalRecord record : records) {
            if (record.recordType() == RecordType.INPUT_APPLIED.id()
                    && record.linkType() == LinkType.FREEZE_ACK.id()) {
                durableFreezeAcks.add(record.linkSeq());
            }
        }
        long expected = baseline.accountSeq() + 1;
        int index = 0;
        while (index < records.size()) {
            long opSeq = records.get(index).opSeq();
            if (opSeq != expected) {
                throw new IllegalStateException("account WAL opSeq gap: expected " + expected
                        + ", next journal opSeq " + opSeq);
            }
            WalRecord journal = null;
            int end = index;
            while (end < records.size() && records.get(end).opSeq() == opSeq) {
                WalRecord record = records.get(end);
                if (record.recordType() == RecordType.APPLY_ORDER.id()) {
                    if (journal != null) {
                        throw new IllegalStateException("duplicate APPLY_ORDER journal for "
                                + "account opSeq " + opSeq);
                    }
                    journal = record;
                }
                end++;
            }
            if (journal == null) {
                throw new IllegalStateException("account opSeq " + opSeq
                        + " has no APPLY_ORDER journal");
            }
            if (!(journal.inputRef() instanceof PeerInputRef peer)) {
                throw new IllegalStateException("APPLY_ORDER journal has non-peer input: "
                        + "opSeq=" + opSeq + ", inputRef=" + journal.inputRef());
            }
            InputLinkKey key = new InputLinkKey(peer.fromModule(), peer.fromLinkType(),
                    peer.fromLinkSeq());
            byte[] payload = inputPayloads.get(key);
            if (payload == null) {
                throw new IllegalStateException("missing input payload for account opSeq "
                        + opSeq + ": " + key);
            }

            long current = accountOperationService.currentSeq();
            if (opSeq <= current) {
                throw new IllegalStateException("account replay opSeq " + opSeq
                        + " is not after current accountSeq " + current);
            }
            accountOperationService.restoreSeq(opSeq - 1);
            applyAccountInput(opSeq, peer, payload, durableFreezeAcks);

            long applied = accountOperationService.currentSeq();
            if (applied != opSeq) {
                throw new IllegalStateException("account replay allocated opSeq " + applied
                        + " but journal expects " + opSeq);
            }
            expected = opSeq + 1;
            index = end;
        }
    }

    private void applyAccountInput(long opSeq, PeerInputRef peer, byte[] payload,
                                   Set<Long> durableFreezeAcks) {
        LinkType linkType = LinkType.fromId(peer.fromLinkType());
        // 回放输入携带原始 opSeq；Kafka 流水 / offset-seq / seq-info 进入 account committer，
        // 由队列开关 + offset_seq 归档水位过滤后投递。Aeron 回执与 journal 由 service 的
        // 回放分支抑制。
        BatchOutput output =
                BatchOutput.replay("seq-replay-account", accountCommitPipeline, opSeq);
        switch (linkType) {
            case FREEZE -> {
                if (peer.fromModule() != ModuleId.ORDER.id()) {
                    throw new IllegalStateException("FREEZE input must come from ORDER: "
                            + peer);
                }
                AeronFreezeCommandsBatch batch = codec.decodeFreezeBatch(payload);
                // 回放强制走串行 apply，返回值带本批冻结结果，可用于派生回执。
                AccountOperationResult result =
                        accountOperationService.executeFreezeCommands(batch, output);
                // 回放不重新分配 2003 序号，但每条已应用冻结都对应一个 ack；
                // 快照之后应用过的冻结必须把 ack 发送水位推进到输入 linkSeq。
                accountSeqWatermarks.observeSendFreezeAckSeq(batch.linkSeq());
                if (!durableFreezeAcks.contains(batch.linkSeq())) {
                    // 崩溃窗口：冻结已应用、回执 WAL 未落盘。按回放结果补写回执 WAL，
                    // 并等待它写入后再做队列同步（同步按 WAL 缺口补发 2003）。
                    accountOperationService.persistDerivedFreezeAck(opSeq, batch, result);
                    // 队列同步按 WAL 索引读缺口，必须等 flusher 建立索引（≤500ms）。
                    seqClient.awaitLinkIndexed(ModuleId.ACCOUNT, LinkType.FREEZE_ACK,
                            batch.linkSeq());
                }
            }
            case SETTLE -> {
                if (peer.fromModule() != ModuleId.ORDER.id()) {
                    throw new IllegalStateException("SETTLE input must come from ORDER: "
                            + peer);
                }
                AeronSettlementBatch batch = codec.decodeSettlementBatch(payload);
                accountOperationService.executeSettlements(batch, output);
                // 清算没有真实回执，但 sendSettleAckSeq 与输入 linkSeq 强对标。
                accountSeqWatermarks.observeSendSettleAckSeq(batch.linkSeq());
            }
            case DEPOSIT -> {
                if (peer.fromModule() != ModuleId.ADMIN.id()) {
                    throw new IllegalStateException("DEPOSIT input must come from ADMIN: "
                            + peer);
                }
                AeronDepositCommandsBatch batch = codec.decodeDepositBatch(payload);
                accountOperationService.executeDepositCommands(batch, output);
                // 充提没有真实回执，sendDepositResultSeq 与输入 linkSeq 强对标。
                accountSeqWatermarks.observeSendDepositResultSeq(batch.linkSeq());
            }
            default -> throw new IllegalStateException("unsupported account input linkType: "
                    + linkType + ", peer=" + peer);
        }
    }

    /**
     * 从 APPLY_ORDER journal 收集输入参数块范围，按 (sender, linkType) 分组后
     * 用 linkSeq 区间读取发送方链路文件。
     */
    private Map<InputLinkKey, byte[]> loadAccountInputPayloads(List<WalRecord> records) {
        Map<LinkRangeKey, long[]> ranges = new LinkedHashMap<>();
        for (WalRecord record : records) {
            if (record.recordType() != RecordType.APPLY_ORDER.id()
                    || !(record.inputRef() instanceof PeerInputRef peer)) {
                continue;
            }
            LinkRangeKey key = new LinkRangeKey(peer.fromModule(), peer.fromLinkType());
            long[] range = ranges.computeIfAbsent(key,
                    ignored -> new long[]{Long.MAX_VALUE, 0L});
            range[0] = Math.min(range[0], peer.fromLinkSeq());
            range[1] = Math.max(range[1], peer.fromLinkSeq());
        }
        Map<InputLinkKey, byte[]> payloads = new HashMap<>();
        for (Map.Entry<LinkRangeKey, long[]> entry : ranges.entrySet()) {
            LinkRangeKey key = entry.getKey();
            long[] range = entry.getValue();
            LinkType linkType = LinkType.fromId(key.linkType());
            List<byte[]> raw = seqClient.readLinkRange(ModuleId.fromId(key.module()),
                    linkType, range[0], range[1], READ_MAX_BYTES, READ_MAX_RECORDS);
            for (byte[] bytes : raw) {
                WalRecord record = WalRecordCodec.decode(bytes);
                payloads.put(new InputLinkKey(key.module(), key.linkType(), record.linkSeq()),
                        aeronPayload(record));
            }
        }
        return payloads;
    }

    // ------------------------------------------------------------------
    // 辅助
    // ------------------------------------------------------------------

    private List<WalRecord> readByOpSeq(ModuleId module, long fromOpSeq) {
        List<byte[]> raw = seqClient.readByOpSeq(module, fromOpSeq,
                READ_MAX_BYTES, READ_MAX_RECORDS);
        List<WalRecord> records = new ArrayList<>(raw.size());
        for (byte[] bytes : raw) {
            records.add(WalRecordCodec.decode(bytes));
        }
        return records;
    }

    private static byte[] aeronPayload(WalRecord record) {
        for (WalOutput output : record.outputs()) {
            if (output instanceof AeronWalOutput aeron) {
                return aeron.payload();
            }
        }
        throw new IllegalStateException("record has no aeron output: module=" + record.module()
                + ", opSeq=" + record.opSeq());
    }

    @SuppressWarnings("unchecked")
    private static <T> List<ConsumerRecord<String, T>> cast(
            List<ConsumerRecord<String, ?>> records, Class<T> type) {
        for (ConsumerRecord<String, ?> record : records) {
            if (record.value() != null && !type.isInstance(record.value())) {
                throw new IllegalStateException("unexpected replay record type: expected="
                        + type.getName() + ", actual=" + record.value().getClass().getName());
            }
        }
        return (List<ConsumerRecord<String, T>>) (List<?>) records;
    }

    private String topic(String key) {
        String value = kafkaProperties.topics().get(key);
        if (value == null || value.isBlank()) {
            throw new IllegalStateException("missing app.kafka.topics." + key);
        }
        return value;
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

    /** 账户输入参数块在链路空间的唯一键。 */
    private record InputLinkKey(int module, int linkType, long linkSeq) {
    }

    /** 按 (sender, linkType) 聚合的 linkSeq 读取区间。 */
    private record LinkRangeKey(int module, int linkType) {
    }
}
