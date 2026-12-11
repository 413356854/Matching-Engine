package com.me.order.recovery;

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
import com.me.seq.protocol.LinkType;
import com.me.seq.protocol.ModuleId;
import com.me.seq.protocol.OrderIndexPage;
import com.me.seq.protocol.OrderWalIndexEntry;
import com.me.seq.protocol.WalOutput;
import com.me.seq.protocol.WalRecord;
import com.me.seq.protocol.WalRecordCodec;
import com.me.shared.event.AeronFreezeResultBatch;
import com.me.shared.order.OrderCancelBatch;
import com.me.shared.order.OrderCommandBatch;
import com.me.snapshot.SnapshotRecoveryProperties;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.boot.autoconfigure.condition.ConditionalOnExpression;
import org.springframework.stereotype.Component;

/**
 * 委托模块的 WAL 回放（phase 70，委托主段）。
 *
 * <p>输入源是 {@code order/order-opseq-<start>-<end>.log}（{@link OrderWalIndexEntry}）：
 * 每个 opSeq 对应一次输入，索引只保留定位信息，参数按 linkType 分别读取：
 * <ul>
 *   <li>{@link OrderWalIndexEntry#LINK_KAFKA}：按 topicId/partition/offset 到 Kafka
 *       取回原始下单 / 撤单记录（{@link ReplayInputFetcher}）；</li>
 *   <li>{@code ACCOUNT/FREEZE_ACK}：按 linkSeq 到账户链路文件
 *       {@code order/account-freeze-ack-<start>-<end>.log} 取回执参数块。</li>
 * </ul>
 *
 * <p>同一 opSeq 的 journal + 完成记录会写两行索引：只有 journal、没有完成记录说明
 * 原始执行在写完成记录前中断，该回执不进入连续水位、也不在这里应用，留给队列缺口
 * 回补走 live 路径完整重做（含清算输出）。
 *
 * <p>索引按页读取（每页 ≤100 个 opSeq），只把当前页的 Kafka 记录 / 回执参数加载进内存。
 * 发送链路水位不再逐条从 WAL 头推进，而是直接取链路文件的最后 linkSeq
 * （{@code WATERMARK_REQ}），保证回放后 live 分配从正确位置继续。
 */
@Component
@ConditionalOnExpression("${app.kafka.enabled:true} and ${app.seq-receiver.replay-on-start:true}")
public final class OrderWalReplay {

    private static final int READ_MAX_BYTES = 256 * 1024;
    /** 每页 opSeq 组数：读一页回放一页，不堆积整段索引。 */
    private static final int READ_MAX_RECORDS = 100;

    private final SeqWatermarkClient seqClient;
    private final OrderOperationService orderOperationService;
    private final OrderSeqWatermarks orderSeqWatermarks;
    private final AeronCodec codec;
    private final KafkaClientFactory clientFactory;
    private final KafkaClientProperties kafkaProperties;
    private final SnapshotRecoveryProperties recoveryProperties;
    private final ModuleCommitPipeline orderCommitPipeline;
    private final OrderReplayBaseline replayBaseline;
    private final String orderCommandTopic;
    private final String orderCancelTopic;
    private final int orderCommandTopicId;
    private final int orderCancelTopicId;

    public OrderWalReplay(
            SeqWatermarkClient seqClient,
            OrderOperationService orderOperationService,
            OrderSeqWatermarks orderSeqWatermarks,
            AeronCodec codec,
            KafkaClientFactory clientFactory,
            KafkaClientProperties kafkaProperties,
            SnapshotRecoveryProperties recoveryProperties,
            @Qualifier("orderCommitPipeline") ModuleCommitPipeline orderCommitPipeline,
            OrderReplayBaseline replayBaseline) {
        this.seqClient = seqClient;
        this.orderOperationService = orderOperationService;
        this.orderSeqWatermarks = orderSeqWatermarks;
        this.codec = codec;
        this.clientFactory = clientFactory;
        this.kafkaProperties = kafkaProperties;
        this.recoveryProperties = recoveryProperties;
        this.orderCommitPipeline = orderCommitPipeline;
        this.replayBaseline = replayBaseline;
        this.orderCommandTopic = topic("order-commands");
        this.orderCancelTopic = topic("order-cancels");
        this.orderCommandTopicId = TopicIds.topicId(orderCommandTopic);
        this.orderCancelTopicId = TopicIds.topicId(orderCancelTopic);
    }

    /**
     * 从快照 orderSeq + 1 开始回放 ORDER 输入索引。
     *
     * <p>必须晚于账户段：账户回放可能补写 FREEZE_ACK WAL，这里读取回执参数时要能看到。
     */
    public void replay(OrderInputOffsets inputOffsets) {
        long ackNext = orderSeqWatermarks.recvFreezeAckSeq() + 1;
        Set<Long> appliedAcks = new HashSet<>();
        long cursor = replayBaseline.orderSeq() + 1;
        try (ReplayInputFetcher inputFetcher =
                     new ReplayInputFetcher(clientFactory, kafkaProperties, recoveryProperties)) {
            while (true) {
                OrderIndexPage page = seqClient.readOrderIndexPage(cursor,
                        READ_MAX_BYTES, READ_MAX_RECORDS);
                List<OrderWalIndexEntry> entries = page.entries();
                if (entries.isEmpty()) {
                    break;
                }
                replayPage(entries, inputFetcher, inputOffsets, appliedAcks);
                // 每页推进一次连续回执前缀，集合只保留缺口附近的应用结果。
                while (appliedAcks.remove(ackNext)) {
                    ackNext++;
                }
                long ackFloor = ackNext;
                appliedAcks.removeIf(seq -> seq < ackFloor);
                if (!page.hasMore()) {
                    break;
                }
                long next = page.lastOpSeq() + 1;
                if (next <= cursor) {
                    throw new IllegalStateException("order index page did not advance: cursor="
                            + cursor + ", lastOpSeq=" + page.lastOpSeq());
                }
                cursor = next;
            }
        }
        // 接收水位只覆盖本段真正应用过的连续回执前缀；未应用的回执留给队列缺口回补。
        orderSeqWatermarks.restoreRecvFreezeAckSeq(ackNext - 1);
        // 前缀之上、回放已经应用过的回执：队列回补会从缺口开始整段重发，dispatcher
        // 必须跳过这些 linkSeq，否则会二次撮合（新 fatal 策略下就是启动即 fatal）。
        orderSeqWatermarks.seedReplayedAcks(appliedAcks);
        // 索引不再携带出站 linkSeq：发送水位直接跟随链路文件的最后序号。
        orderSeqWatermarks.observeSendFreezeSeq(
                seqClient.durableLinkSeqStrict(ModuleId.ORDER, LinkType.FREEZE.id()));
        orderSeqWatermarks.observeSendSettleSeq(
                seqClient.durableLinkSeqStrict(ModuleId.ORDER, LinkType.SETTLE.id()));
    }

    /**
     * 回放一页索引：先按 opSeq 分组，再按 linkType 取输入参数。
     */
    void replayPage(List<OrderWalIndexEntry> entries, ReplayInputFetcher inputFetcher,
                    OrderInputOffsets inputOffsets, Set<Long> appliedAcks) {
        Map<Long, List<OrderWalIndexEntry>> groups = new LinkedHashMap<>();
        for (OrderWalIndexEntry entry : entries) {
            groups.computeIfAbsent(entry.opSeq(), ignored -> new ArrayList<>()).add(entry);
        }
        Map<KafkaPosition, ConsumerRecord<String, ?>> kafkaRecords =
                fetchKafkaRecords(groups, inputFetcher);
        Map<Long, AeronFreezeResultBatch> ackBatches = loadAckPayloads(groups);

        for (Map.Entry<Long, List<OrderWalIndexEntry>> group : groups.entrySet()) {
            long opSeq = group.getKey();
            List<OrderWalIndexEntry> items = group.getValue();
            OrderWalIndexEntry input = items.get(0);
            if (input.kafka()) {
                replayKafkaInput(input, opSeq, kafkaRecords, inputOffsets);
            } else if (input.linkSeq() > 0) {
                if (!input.freezeAck()) {
                    throw new IllegalStateException("unsupported order index peer linkType="
                            + input.linkType() + ", opSeq=" + opSeq);
                }
                if (!ackCompleted(items)) {
                    // journal-only：不推进连续水位、不应用，交给队列缺口回补走 live 重做。
                    // 必须消耗该 opSeq，避免下一条 live 输入复用序号后与残留 journal 混组。
                    orderOperationService.restoreSeq(opSeq);
                    continue;
                }
                AeronFreezeResultBatch batch = ackBatches.get(input.linkSeq());
                if (batch == null) {
                    throw new IllegalStateException("missing FREEZE_ACK for linkSeq "
                            + input.linkSeq() + ": not found in account WAL");
                }
                replayAck(batch, opSeq, appliedAcks);
            } else {
                throw new IllegalStateException("unsupported order index linkType="
                        + input.linkType() + ", opSeq=" + opSeq);
            }
        }
    }

    /** 按 topic 批量取回本页的 Kafka 输入；返回 (topicId, partition, offset) → record。 */
    private Map<KafkaPosition, ConsumerRecord<String, ?>> fetchKafkaRecords(
            Map<Long, List<OrderWalIndexEntry>> groups, ReplayInputFetcher inputFetcher) {
        Map<Integer, List<OrderWalIndexEntry>> byTopic = new LinkedHashMap<>();
        for (List<OrderWalIndexEntry> group : groups.values()) {
            OrderWalIndexEntry input = group.get(0);
            if (input.kafka()) {
                byTopic.computeIfAbsent(input.topicId(), ignored -> new ArrayList<>())
                        .add(input);
            }
        }
        Map<KafkaPosition, ConsumerRecord<String, ?>> result = new HashMap<>();
        for (Map.Entry<Integer, List<OrderWalIndexEntry>> entry : byTopic.entrySet()) {
            String topic = kafkaTopic(entry.getKey());
            List<ReplayMapping> mappings = new ArrayList<>(entry.getValue().size());
            for (OrderWalIndexEntry indexEntry : entry.getValue()) {
                mappings.add(new ReplayMapping(topic, indexEntry.partition(),
                        indexEntry.offset(), indexEntry.opSeq()));
            }
            List<ConsumerRecord<String, ?>> fetched = inputFetcher.fetch(topic, mappings);
            for (int index = 0; index < mappings.size(); index++) {
                ReplayMapping mapping = mappings.get(index);
                result.put(new KafkaPosition(entry.getKey(), mapping.partition(),
                        mapping.offset()), fetched.get(index));
            }
        }
        return result;
    }

    /** 本页完整回执的参数块：按 linkSeq 从账户 FREEZE_ACK 链路文件读取。 */
    private Map<Long, AeronFreezeResultBatch> loadAckPayloads(
            Map<Long, List<OrderWalIndexEntry>> groups) {
        long min = Long.MAX_VALUE;
        long max = 0;
        for (List<OrderWalIndexEntry> group : groups.values()) {
            OrderWalIndexEntry input = group.get(0);
            if (!input.kafka() && input.linkSeq() > 0 && input.freezeAck()
                    && ackCompleted(group)) {
                min = Math.min(min, input.linkSeq());
                max = Math.max(max, input.linkSeq());
            }
        }
        if (max < min) {
            return Map.of();
        }
        Map<Long, AeronFreezeResultBatch> payloads = new HashMap<>();
        List<byte[]> raw = seqClient.readLinkRange(ModuleId.ACCOUNT, LinkType.FREEZE_ACK,
                min, max, READ_MAX_BYTES, READ_MAX_RECORDS);
        for (byte[] bytes : raw) {
            WalRecord record = WalRecordCodec.decode(bytes);
            payloads.put(record.linkSeq(), codec.decodeFreezeResultBatch(aeronPayload(record)));
        }
        return payloads;
    }

    private void replayKafkaInput(OrderWalIndexEntry input, long opSeq,
                                  Map<KafkaPosition, ConsumerRecord<String, ?>> kafkaRecords,
                                  OrderInputOffsets inputOffsets) {
        String topic = kafkaTopic(input.topicId());
        ConsumerRecord<String, ?> record = kafkaRecords.get(new KafkaPosition(
                input.topicId(), input.partition(), input.offset()));
        if (record == null) {
            throw new IllegalStateException("failed to fetch order input: topic=" + topic
                    + ", partition=" + input.partition() + ", offset=" + input.offset());
        }
        long current = orderOperationService.currentSeq();
        if (opSeq <= current) {
            throw new IllegalStateException("order replay opSeq " + opSeq
                    + " is not after current orderSeq " + current);
        }
        orderOperationService.restoreSeq(opSeq - 1);
        // 本输入已按索引重放，per-partition 起点至少推进到 offset。
        inputOffsets.merge(topic, input.partition(), input.offset());
        List<ConsumerRecord<String, ?>> single = List.of(record);
        BatchOutput output = BatchOutput.replay("seq-replay-order", orderCommitPipeline, opSeq);
        if (topic.equals(orderCommandTopic)) {
            orderOperationService.executeCommands(
                    cast(single, OrderCommandBatch.class), output);
        } else {
            orderOperationService.executeCancels(
                    cast(single, OrderCancelBatch.class), output);
        }
        long applied = orderOperationService.currentSeq();
        if (applied != opSeq) {
            throw new IllegalStateException("order replay allocated opSeq " + applied
                    + " but index expects " + opSeq);
        }
    }

    private void replayAck(AeronFreezeResultBatch batch, long opSeq, Set<Long> appliedAcks) {
        long current = orderOperationService.currentSeq();
        if (opSeq <= current) {
            throw new IllegalStateException("order replay opSeq " + opSeq
                    + " is not after current orderSeq " + current);
        }
        orderOperationService.restoreSeq(opSeq - 1);
        BatchOutput output = BatchOutput.replay("seq-replay-order", orderCommitPipeline, opSeq);
        // 并行回执 handler 的完成顺序不等于 linkSeq 顺序；ordered 版本不做水位检查 /
        // 推进，接收水位在全部回执重放后按连续前缀统一恢复。
        orderOperationService.executeFreezeResultsOrdered(batch, output);
        appliedAcks.add(batch.linkSeq());
        long applied = orderOperationService.currentSeq();
        if (applied != opSeq) {
            throw new IllegalStateException("order replay allocated opSeq " + applied
                    + " but index expects " + opSeq);
        }
    }

    /**
     * 回执输入是否完整：journal 之外还有完成记录（同 opSeq 两行），或单行的
     * {@code ..._DONE} 完成记录（源 WAL 记录带 Aeron 输出）。
     */
    private static boolean ackCompleted(List<OrderWalIndexEntry> group) {
        if (group.size() > 1) {
            return true;
        }
        for (OrderWalIndexEntry entry : group) {
            if (entry.done()) {
                return true;
            }
        }
        return false;
    }

    private String kafkaTopic(int topicId) {
        if (topicId == orderCommandTopicId) {
            return orderCommandTopic;
        }
        if (topicId == orderCancelTopicId) {
            return orderCancelTopic;
        }
        throw new IllegalStateException("unsupported order Kafka input topicId: " + topicId);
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

    /** (topicId, partition, offset) → 原始 Kafka 记录。 */
    private record KafkaPosition(int topicId, int partition, long offset) {
    }
}
