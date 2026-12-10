package com.me.order.recovery;

import com.me.kafka.KafkaClientProperties;
import com.me.matching.service.MatchingEngine;
import com.me.order.service.OrderOperationService;
import com.me.order.service.OrderSeqWatermarks;
import com.me.order.service.OrderService;
import com.me.snapshot.SnapshotRecoveryException;
import com.me.snapshot.SnapshotRecoveryProperties;
import com.me.snapshot.dto.OrderLinkSeqSnapshot;
import com.me.snapshot.dto.SnapshotPayload;
import com.me.snapshot.dto.TopicPartitionOffset;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.common.errors.UnknownTopicOrPartitionException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Component;

/**
 * 委托模块自己的快照恢复：订单状态、订单簿、orderSeq、委托链路水位，以及委托
 * Kafka 输入链路的拓扑校验。
 *
 * <p>快照文件的选择、加载与校验由 {@code com.me.snapshot.SnapshotRecoveryService}
 * 统一完成，再把 {@link SnapshotPayload} 交给本组件。
 */
@Component
@ConditionalOnProperty(name = "app.kafka.enabled", havingValue = "true", matchIfMissing = true)
public class OrderSnapshotRecovery {

    private static final Logger log = LoggerFactory.getLogger(OrderSnapshotRecovery.class);
    private static final long OFFSET_RETRY_DELAY_MS = 500L;

    private final OrderService orderService;
    private final MatchingEngine matchingEngine;
    private final OrderOperationService orderOperationService;
    private final OrderSeqWatermarks orderSeqWatermarks;
    private final OrderReplayBaseline replayBaseline;
    private final AdminClient adminClient;
    private final KafkaClientProperties kafkaProperties;
    private final SnapshotRecoveryProperties properties;

    public OrderSnapshotRecovery(OrderService orderService,
                                 MatchingEngine matchingEngine,
                                 OrderOperationService orderOperationService,
                                 OrderSeqWatermarks orderSeqWatermarks,
                                 OrderReplayBaseline replayBaseline,
                                 @Qualifier("snapshotAdminClient") AdminClient adminClient,
                                 KafkaClientProperties kafkaProperties,
                                 SnapshotRecoveryProperties properties) {
        this.orderService = orderService;
        this.matchingEngine = matchingEngine;
        this.orderOperationService = orderOperationService;
        this.orderSeqWatermarks = orderSeqWatermarks;
        this.replayBaseline = replayBaseline;
        this.adminClient = adminClient;
        this.kafkaProperties = kafkaProperties;
        this.properties = properties;
    }

    /**
     * 校验快照记录的 Kafka 拓扑与当前配置一致：topic 名、分区数、消费组都必须在
     * 同一个输入空间下，快照 offset 才有意义。
     */
    public void validateTopology(List<TopicPartitionOffset> inputOffsets) {
        List<ExpectedTarget> expected = expectedInputTargets();
        Set<String> expectedTopics = new HashSet<>();
        expected.forEach(target -> expectedTopics.add(target.topic()));

        Map<String, Integer> partitionCounts = describePartitionCounts(expectedTopics);
        validateInputOffsets(inputOffsets, expected, partitionCounts);
    }

    /**
     * 恢复委托内存状态；快照加载后 orderSeq 必须正好停在快照水位。
     *
     * <p>必须在本模块的 consumer 启动前执行（phase 10）。
     */
    public void restore(SnapshotPayload payload) {
        orderService.restoreState(payload.orderState());
        // 撮合内核是委托模块的进程内子包，订单簿随委托状态一起恢复。
        matchingEngine.restore(payload.books());
        orderOperationService.restoreSeq(payload.orderSeq());

        OrderLinkSeqSnapshot link = payload.orderLinkSeqs();
        orderSeqWatermarks.restoreSendFreezeSeq(link.sendFreezeSeq());
        orderSeqWatermarks.restoreRecvFreezeAckSeq(link.recvFreezeAckSeq());
        orderSeqWatermarks.restoreSendSettleSeq(link.sendSettleSeq());
        orderSeqWatermarks.restoreRecvSettleAckSeq(link.recvSettleAckSeq());

        if (orderOperationService.currentSeq() < payload.orderSeq()) {
            throw new SnapshotRecoveryException(
                    "order snapshot load did not advance orderSeq to the snapshot watermark: "
                            + "orderSeq=" + orderOperationService.currentSeq()
                            + " (snapshot " + payload.orderSeq() + ")");
        }
        // 本模块的 WAL 回放从快照水位 + 1 开始，由 OrderWalReplay 自己读取。
        replayBaseline.restore(payload.orderSeq());
    }

    /**
     * 委托模块的两条 Kafka 输入链路，以及它们与消费组的固定绑定。
     *
     * <p>账户的冻结 / 清算、委托的冻结回执都已走 Aeron，快照不再记录这些 Kafka offset；
     * 状态恢复依赖 {@code accountSeq / orderSeq} 与各自的链路水位。
     *
     * <p>顺序与 {@code SnapshotService.inputTargets} 保持一致；消费组名称来自
     * {@code app.kafka.groups}，必须与快照记录、Kafka 实际提交 offset 的组一致。
     */
    private List<ExpectedTarget> expectedInputTargets() {
        return List.of(
                new ExpectedTarget(topic("order-commands"), group("order")),
                new ExpectedTarget(topic("order-cancels"), group("order-cancel")));
    }

    /**
     * 读取 topic 分区数。
     *
     * <p>{@link com.me.kafka.KafkaTopicInitializer} 在 phase 0 异步建 topic，可能还没完成；
     * 恢复需要这些 topic，因此在 admin 超时内轮询等待 UnknownTopicOrPartition。
     */
    private Map<String, Integer> describePartitionCounts(Set<String> topics) {
        long deadline = System.nanoTime()
                + TimeUnit.MILLISECONDS.toNanos(properties.adminTimeoutMs());
        while (true) {
            try {
                Map<String, TopicDescription> descriptions = adminClient
                        .describeTopics(topics)
                        .allTopicNames()
                        .get(remainingMillis(deadline), TimeUnit.MILLISECONDS);
                Map<String, Integer> counts = new HashMap<>(descriptions.size() * 2);
                descriptions.forEach((topic, description) ->
                        counts.put(topic, description.partitions().size()));
                return counts;
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new SnapshotRecoveryException("interrupted while describing topics");
            } catch (ExecutionException e) {
                if (e.getCause() instanceof UnknownTopicOrPartitionException
                        && System.nanoTime() < deadline) {
                    log.error("snapshot recovery is waiting for topics to be created: {}",
                            e.getCause().getMessage());
                    sleep(OFFSET_RETRY_DELAY_MS);
                    continue;
                }
                throw new SnapshotRecoveryException(
                        "failed to describe snapshot topics: " + e.getCause(), e);
            } catch (TimeoutException e) {
                throw new SnapshotRecoveryException(
                        "timed out describing snapshot topics", e);
            }
        }
    }

    /**
     * 校验委托两条输入 topic 的每个分区都有恢复 offset，且没有多余 / 未知记录。
     *
     * <p>快照写入了每个分区的 committed offset S。恢复时：
     * <ul>
     *   <li>缺少某个分区：该分区从哪开始消费没有依据；</li>
     *   <li>多出未知 topic / 分区：快照与当前拓扑不一致；</li>
     *   <li>消费组不匹配：offset 会落到错误的组。</li>
     * </ul>
     * 因此要求「快照 offset 集合 == 当前 topic×分区集合」。
     */
    private void validateInputOffsets(List<TopicPartitionOffset> offsets,
                                      List<ExpectedTarget> expected,
                                      Map<String, Integer> partitionCounts) {
        Map<String, ExpectedTarget> byTopic = new HashMap<>();
        for (ExpectedTarget target : expected) {
            byTopic.put(target.topic(), target);
            int partitions = partitionCounts.getOrDefault(target.topic(), 0);
            if (partitions <= 0) {
                throw new SnapshotRecoveryException("snapshot input topic not found: "
                        + target.topic());
            }
        }

        Set<String> seen = new HashSet<>();
        for (TopicPartitionOffset offset : offsets) {
            ExpectedTarget target = byTopic.get(offset.topic());
            if (target == null) {
                throw new SnapshotRecoveryException("snapshot references unexpected input topic "
                        + offset.topic());
            }
            if (!target.group().equals(offset.group())) {
                throw new SnapshotRecoveryException("snapshot input topic " + offset.topic()
                        + " uses consumer group " + offset.group() + " but the running config "
                        + "expects " + target.group());
            }
            int partitions = partitionCounts.getOrDefault(offset.topic(), 0);
            if (offset.partition() >= partitions) {
                throw new SnapshotRecoveryException("snapshot input offset " + offset.topic()
                        + "/" + offset.partition() + " exceeds current partition count "
                        + partitions);
            }
            String key = offset.topic() + "|" + offset.group() + "|" + offset.partition();
            if (!seen.add(key)) {
                throw new SnapshotRecoveryException("duplicate snapshot input offset: " + key);
            }
        }

        for (ExpectedTarget target : expected) {
            int partitions = partitionCounts.get(target.topic());
            for (int partition = 0; partition < partitions; partition++) {
                String key = target.topic() + "|" + target.group() + "|" + partition;
                if (!seen.contains(key)) {
                    throw new SnapshotRecoveryException("snapshot is missing input offset "
                            + key);
                }
            }
        }
    }

    private String topic(String key) {
        String topic = kafkaProperties.topics().get(key);
        if (topic == null || topic.isBlank()) {
            throw new SnapshotRecoveryException("missing app.kafka.topics." + key);
        }
        return topic;
    }

    private String group(String key) {
        String group = kafkaProperties.groups().get(key);
        if (group == null || group.isBlank()) {
            throw new SnapshotRecoveryException("missing app.kafka.groups." + key);
        }
        return group;
    }

    private static long remainingMillis(long deadlineNanos) {
        long remaining = TimeUnit.NANOSECONDS.toMillis(deadlineNanos - System.nanoTime());
        if (remaining <= 0) {
            throw new SnapshotRecoveryException("snapshot offset reset timed out");
        }
        return remaining;
    }

    private static void sleep(long millis) {
        try {
            Thread.sleep(millis);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new SnapshotRecoveryException(
                    "interrupted while waiting for consumer group members to expire");
        }
    }

    private record ExpectedTarget(String topic, String group) {
    }
}
