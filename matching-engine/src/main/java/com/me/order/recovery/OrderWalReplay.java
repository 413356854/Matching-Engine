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
import com.me.seq.protocol.KafkaInputRef;
import com.me.seq.protocol.LinkType;
import com.me.seq.protocol.ModuleId;
import com.me.seq.protocol.PeerInputRef;
import com.me.seq.protocol.WalOutput;
import com.me.seq.protocol.WalRecord;
import com.me.seq.protocol.WalRecordCodec;
import com.me.seq.protocol.WalRecordPage;
import com.me.shared.event.AeronFreezeResultBatch;
import com.me.shared.order.OrderCancelBatch;
import com.me.shared.order.OrderCommandBatch;
import com.me.snapshot.SnapshotRecoveryProperties;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.boot.autoconfigure.condition.ConditionalOnExpression;
import org.springframework.stereotype.Component;

/**
 * 委托模块自己的序列号 WAL 回放（phase 70，委托主段）。
 *
 * <p>按 order opSeq 升序回放：每个 opSeq 对应一条输入——下单 / 撤单的 Kafka 原记录，
 * 或账户冻结回执（参数来自账户 FREEZE_ACK 链路文件）。回放允许 opSeq 空洞以兼容
 * 旧 WAL；每条记录必须让 service 重新分配出与原始运行相同的 orderSeq。
 *
 * <p>序列号 WAL 是重启恢复的唯一输入源；本组件只处理快照切点之后已经落 WAL 的
 * 记录，未落 WAL 的回执由 {@code SeqQueueService} 的队列缺口回补统一处理。
 *
 * <p>WAL 按页读取（每页 ≤100 条），读一页回放一页；每页只按页内
 * {@code PeerInputRef(FREEZE_ACK)} 聚合 linkSeq 区间到序列号模块取回执参数，
 * 不把整段 WAL / 整个链路文件加载进内存。
 */
@Component
@ConditionalOnExpression("${app.kafka.enabled:true} and ${app.seq-receiver.replay-on-start:true}")
public final class OrderWalReplay {

    private static final int READ_MAX_BYTES = 256 * 1024;
    /** 每页 opSeq 记录数：读一页回放一页，不堆积整段 WAL。 */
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
     * 从快照 orderSeq + 1 开始回放委托 WAL 主段。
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
                // 读一页（≤100 条）回放一页：页内按 FREEZE_ACK linkSeq 聚合出区间，
                // 只到序列号模块读取这些区间的回执参数，不加载整个链路文件。
                WalRecordPage page = seqClient.readByOpSeqPage(ModuleId.ORDER, cursor,
                        READ_MAX_BYTES, READ_MAX_RECORDS);
                List<WalRecord> records = decode(page.records());
                if (records.isEmpty()) {
                    break;
                }
                Map<Long, byte[]> ackPayloads = loadFreezeAckPayloads(records);
                replayOrder(records, ackPayloads, appliedAcks, inputFetcher, inputOffsets);
                // 每页推进一次连续回执前缀，及时丢弃已经连续的回执号，
                // 集合只保留缺口附近的应用结果，不随回放总量增长。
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
                    throw new IllegalStateException("order WAL page did not advance: cursor="
                            + cursor + ", lastOpSeq=" + page.lastOpSeq());
                }
                cursor = next;
            }
        }
        // 接收水位只覆盖本段真正应用过的连续回执前缀；未应用的回执留给队列缺口回补。
        orderSeqWatermarks.restoreRecvFreezeAckSeq(ackNext - 1);
    }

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
     * 从账户链路文件批量读取委托 WAL 中引用到的 FREEZE_ACK 参数块。
     *
     * <p>区间只取委托 WAL 中 {@code PeerInputRef(FREEZE_ACK)} 的 linkSeq 最小/最大范围；
     * 没有引用时不读。未记录在委托 WAL 的回执不在这里补放，由队列缺口回补处理。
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

    private static List<WalRecord> decode(List<byte[]> raw) {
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
}
