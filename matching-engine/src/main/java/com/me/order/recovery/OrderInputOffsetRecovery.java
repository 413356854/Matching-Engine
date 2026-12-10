package com.me.order.recovery;

import com.me.admin.service.OffsetSeqArchiveService;
import com.me.admin.service.OffsetSeqWatermarkView;
import com.me.kafka.KafkaClientFactory;
import com.me.kafka.KafkaClientProperties;
import com.me.kafka.OrderInputOffsets;
import com.me.order.dto.OrderOffsetSeq;
import com.me.order.dto.OrderOffsetSeqBatch;
import com.me.snapshot.SnapshotRecoveryException;
import com.me.snapshot.SnapshotRecoveryProperties;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.ListOffsetsResult;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.PartitionInfo;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.GroupNotEmptyException;
import org.apache.kafka.common.errors.UnknownMemberIdException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Component;

/**
 * 启动恢复时恢复 order-commands / order-cancels 的 consumer 起点。
 *
 * <p>数据源分两段：
 * <ol>
 *   <li><b>基线</b>：{@code tb_offset_seq} order 行的 {@code partition_offsets_json}
 *       （admin 消费 {@code me.order.offset-seq-batch} 的累计 per-partition max）。</li>
 *   <li><b>gap</b>：row 的 {@code kafka_offset} 之后的 offset-seq 记录。恢复线程用专用
 *       consumer（assign/seek，不碰 admin 组）读到 topic 尾部并合并。</li>
 * </ol>
 *
 * <p>row 落后时先等 admin consumer 最多 {@code offset-seq-wait-ms}（默认 5s，每 1s 复查
 * row）；仍未追上则由本类自己读 gap。gap 已被 retention 删除时 fail-fast，提示先恢复
 * offset-seq topic 或由 admin consumer 消费到末尾。
 *
 * <p>WAL replay 之后由 {@link #applyOffsets(OrderInputOffsets)} 把最终 map 以
 * {@code SET} 方式写回两个消费组（允许下调，不能沿用 raise-only）。
 */
@Component
@ConditionalOnProperty(name = "app.kafka.enabled", havingValue = "true", matchIfMissing = true)
public final class OrderInputOffsetRecovery {

    private static final Logger log = LoggerFactory.getLogger(OrderInputOffsetRecovery.class);

    private static final String ORDER_MODULE = "order";
    private static final String OFFSET_SEQ_TOPIC_KEY = "order-offset-seq";
    private static final String ORDER_COMMAND_TOPIC_KEY = "order-commands";
    private static final String ORDER_CANCEL_TOPIC_KEY = "order-cancels";
    private static final String ORDER_GROUP_KEY = "order";
    private static final String ORDER_CANCEL_GROUP_KEY = "order-cancel";
    private static final long RETRY_DELAY_MS = 500L;

    private final OffsetSeqArchiveService archiveService;
    private final KafkaClientFactory clientFactory;
    private final KafkaClientProperties kafkaProperties;
    private final AdminClient adminClient;
    private final SnapshotRecoveryProperties properties;

    public OrderInputOffsetRecovery(
            OffsetSeqArchiveService archiveService,
            KafkaClientFactory clientFactory,
            KafkaClientProperties kafkaProperties,
            @Qualifier("snapshotAdminClient") AdminClient adminClient,
            SnapshotRecoveryProperties properties) {
        this.archiveService = archiveService;
        this.clientFactory = clientFactory;
        this.kafkaProperties = kafkaProperties;
        this.adminClient = adminClient;
        this.properties = properties;
    }

    /**
     * 读取 offset-seq 基线并补齐 gap；必须在 WAL replay 之前调用。
     *
     * <p>不修改任何 consumer 状态；读到的 map 只作为 WAL replay 的初始值。
     */
    public OrderInputOffsets loadBaseline() {
        String offsetSeqTopic = topic(OFFSET_SEQ_TOPIC_KEY);
        OffsetSeqWatermarkView row = archiveService.latest(ORDER_MODULE);
        // 没有 JSON（首次启用 / 旧 row）时从 topic 头部全量重建；否则从 row 的覆盖游标继续。
        if (row == null || row.partitionOffsetsJson() == null
                || row.partitionOffsetsJson().isBlank()) {
            OrderInputOffsets rebuilt = new OrderInputOffsets();
            long lastRead = readOffsetSeq(offsetSeqTopic, -1, -1L, rebuilt);
            if (row != null) {
                // 旧 row 的 kafka_offset 不可信（可能来自另一轮 offset 空间），全量重建
                // 必须覆盖而不是 GREATEST，否则下一次启动会再次判定 row 领先 topic。
                archiveService.resetOrderInputOffsets(row.topic(), row.partitionNo(),
                        lastRead, rebuilt.toJson());
            }
            return rebuilt;
        }

        OrderInputOffsets offsets = OrderInputOffsets.fromJson(row.partitionOffsetsJson());
        long end = endOffset(offsetSeqTopic, row.partitionNo());
        if (row.kafkaOffset() >= end) {
            // row 覆盖游标>=topic 尾：topic 被重置/截断，或 row 来自另一轮数据。
            // 继续用旧 JSON 会让输入 offset 空间错位，必须失败。
            throw new SnapshotRecoveryException("order offset-seq row is ahead of topic end: "
                    + "rowKafkaOffset=" + row.kafkaOffset() + ", end=" + end
                    + "; the topic was reset or belongs to another run. "
                    + "Clear tb_offset_seq / snapshot tables or reset the offset-seq topic, "
                    + "then retry");
        }
        if (row.kafkaOffset() + 1L >= end) {
            return offsets;
        }

        // 先给 admin consumer 一个追上的机会（正常情况下 gap 很小）。
        long waitDeadline = System.nanoTime()
                + TimeUnit.MILLISECONDS.toNanos(properties.offsetSeqWaitMs());
        while (System.nanoTime() < waitDeadline) {
            sleep(Math.min(1_000L, remainingMillis(waitDeadline)));
            OffsetSeqWatermarkView latest = archiveService.latest(ORDER_MODULE);
            if (latest != null && latest.kafkaOffset() > row.kafkaOffset()) {
                row = latest;
                offsets = OrderInputOffsets.fromJson(row.partitionOffsetsJson());
                end = endOffset(offsetSeqTopic, row.partitionNo());
                if (row.kafkaOffset() + 1L >= end) {
                    return offsets;
                }
            }
        }

        // admin consumer 没追上（或当前进程尚未启动它）：恢复线程自己读 gap。
        long lastRead = readOffsetSeq(offsetSeqTopic, row.partitionNo(),
                row.kafkaOffset(), offsets);
        archiveService.updateOrderInputOffsets(row.topic(), row.partitionNo(),
                Math.max(row.kafkaOffset(), lastRead), offsets.toJson());
        return offsets;
    }

    /**
     * 把最终 per-partition 起点 SET 写回两个消费组；允许下调（WAL/offset-seq 比较准）。
     *
     * <p>调用时机：WAL replay 完成之后、Kafka consumer 启动之前。
     */
    public void applyOffsets(OrderInputOffsets offsets) {
        if (offsets == null || offsets.isEmpty()) {
            return;
        }
        String commandTopic = topic(ORDER_COMMAND_TOPIC_KEY);
        String cancelTopic = topic(ORDER_CANCEL_TOPIC_KEY);
        Map<String, Map<TopicPartition, OffsetAndMetadata>> byGroup = new LinkedHashMap<>();
        for (Map.Entry<String, Map<Integer, Long>> topicEntry : offsets.snapshot().entrySet()) {
            String groupKey = groupKey(topicEntry.getKey(), commandTopic, cancelTopic);
            if (groupKey == null) {
                continue;
            }
            String group = group(groupKey);
            Map<TopicPartition, OffsetAndMetadata> partitionOffsets =
                    byGroup.computeIfAbsent(group, ignored -> new LinkedHashMap<>());
            for (Map.Entry<Integer, Long> partitionEntry : topicEntry.getValue().entrySet()) {
                long lastOffset = partitionEntry.getValue();
                if (lastOffset < 0) {
                    continue;
                }
                partitionOffsets.put(
                        new TopicPartition(topicEntry.getKey(), partitionEntry.getKey()),
                        new OffsetAndMetadata(lastOffset + 1L));
            }
        }
        for (Map.Entry<String, Map<TopicPartition, OffsetAndMetadata>> entry
                : byGroup.entrySet()) {
            if (entry.getValue().isEmpty()) {
                continue;
            }
            ensureInputOffsetsNotExpired(entry.getValue());
            applyGroupOffsets(entry.getKey(), entry.getValue());
        }
    }

    /**
     * 起点不能低于 input topic 的 earliest offset：更低说明输入已被 retention 删除，
     * consumer 会触发 OffsetOutOfRange 并 reset，恢复无法保证不丢/不重。
     */
    private void ensureInputOffsetsNotExpired(
            Map<TopicPartition, OffsetAndMetadata> offsets) {
        Map<TopicPartition, OffsetSpec> earliestRequest = new LinkedHashMap<>();
        Map<TopicPartition, OffsetSpec> latestRequest = new LinkedHashMap<>();
        for (TopicPartition partition : offsets.keySet()) {
            earliestRequest.put(partition, OffsetSpec.earliest());
            latestRequest.put(partition, OffsetSpec.latest());
        }
        Map<TopicPartition, ListOffsetsResult.ListOffsetsResultInfo> earliest;
        Map<TopicPartition, ListOffsetsResult.ListOffsetsResultInfo> latest;
        try {
            earliest = adminClient.listOffsets(earliestRequest)
                    .all()
                    .get(properties.adminTimeoutMs(), TimeUnit.MILLISECONDS);
            latest = adminClient.listOffsets(latestRequest)
                    .all()
                    .get(properties.adminTimeoutMs(), TimeUnit.MILLISECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new SnapshotRecoveryException(
                    "interrupted while reading input topic offsets");
        } catch (ExecutionException | TimeoutException e) {
            throw new SnapshotRecoveryException(
                    "failed to read input topic offsets", e);
        }
        for (Map.Entry<TopicPartition, OffsetAndMetadata> entry : offsets.entrySet()) {
            TopicPartition partition = entry.getKey();
            long next = entry.getValue().offset();
            ListOffsetsResult.ListOffsetsResultInfo beginInfo = earliest.get(partition);
            if (beginInfo != null && next < beginInfo.offset()) {
                throw new SnapshotRecoveryException("input topic retention removed records "
                        + "needed by order recovery: partition=" + partition
                        + ", start=" + next + ", earliest=" + beginInfo.offset());
            }
            ListOffsetsResult.ListOffsetsResultInfo endInfo = latest.get(partition);
            if (endInfo != null && next > endInfo.offset()) {
                throw new SnapshotRecoveryException("input topic offset space was reset: "
                        + "partition=" + partition + ", start=" + next
                        + ", logEnd=" + endInfo.offset()
                        + "; clear tb_offset_seq or the offset-seq topic first");
            }
        }
    }

    private void applyGroupOffsets(String group,
                                   Map<TopicPartition, OffsetAndMetadata> offsets) {
        long deadline = System.nanoTime()
                + TimeUnit.MILLISECONDS.toNanos(properties.offsetTimeoutMs());
        while (true) {
            try {
                adminClient.alterConsumerGroupOffsets(group, offsets)
                        .all()
                        .get(remainingMillis(deadline), TimeUnit.MILLISECONDS);
                log.debug("order input offsets applied: group={}, offsets={}", group, offsets);
                return;
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new SnapshotRecoveryException(
                        "interrupted while applying order input offsets for " + group);
            } catch (ExecutionException e) {
                boolean memberActive = e.getCause() instanceof GroupNotEmptyException
                        || e.getCause() instanceof UnknownMemberIdException;
                if (memberActive && System.nanoTime() < deadline) {
                    log.error("consumer group {} still has active members; retrying order "
                            + "input offset apply", group);
                    sleep(RETRY_DELAY_MS);
                    continue;
                }
                throw new SnapshotRecoveryException(
                        "failed to apply order input offsets for " + group + ": "
                                + e.getCause(), e);
            } catch (TimeoutException e) {
                throw new SnapshotRecoveryException(
                        "timed out applying order input offsets for " + group, e);
            }
        }
    }

    /**
     * 从 offset-seq topic 读取并合并。
     *
     * @param rowPartition  row 覆盖的分区；-1 表示无 row（从所有分区头部读）
     * @param rowKafkaOffset row 的覆盖 offset；rowPartition>=0 时从该值 + 1 开始
     * @return 读到的最大的 offset-seq record offset（无记录返回 -1）
     */
    private long readOffsetSeq(String offsetSeqTopic, int rowPartition, long rowKafkaOffset,
                               OrderInputOffsets offsets) {
        try (KafkaConsumer<String, OrderOffsetSeqBatch> consumer =
                     clientFactory.createConsumer("offset-seq-catchup", "offset-seq-catchup",
                             OrderOffsetSeqBatch.class, 1_000, 200)) {
            List<TopicPartition> partitions = partitionsOf(consumer, offsetSeqTopic);
            Map<TopicPartition, Long> beginnings = consumer.beginningOffsets(partitions);
            Map<TopicPartition, Long> ends = consumer.endOffsets(partitions);
            Map<TopicPartition, Long> nextOffsets = new HashMap<>();
            for (TopicPartition partition : partitions) {
                long beginning = beginnings.getOrDefault(partition, 0L);
                long end = ends.getOrDefault(partition, 0L);
                long start = beginning;
                if (rowPartition >= 0 && partition.partition() == rowPartition) {
                    start = rowKafkaOffset + 1L;
                }
                if (start > end) {
                    throw new SnapshotRecoveryException("order offset-seq topic was reset or "
                            + "truncated: partition=" + partition + ", start=" + start
                            + ", end=" + end);
                }
                if (start < beginning) {
                    throw new SnapshotRecoveryException("order offset-seq gap was removed by "
                            + "retention: partition=" + partition + ", start=" + start
                            + ", earliest=" + beginning
                            + "; restore the topic or consume it to the end first");
                }
                if (start < end) {
                    nextOffsets.put(partition, start);
                }
            }
            if (nextOffsets.isEmpty()) {
                return -1L;
            }
            consumer.assign(partitions);
            for (Map.Entry<TopicPartition, Long> entry : nextOffsets.entrySet()) {
                consumer.seek(entry.getKey(), entry.getValue());
            }

            long deadline = System.nanoTime()
                    + TimeUnit.MILLISECONDS.toNanos(properties.offsetSeqReadTimeoutMs());
            long lastRead = -1L;
            while (!nextOffsets.isEmpty()) {
                if (System.nanoTime() >= deadline) {
                    throw new SnapshotRecoveryException("timed out reading order offset-seq gap: "
                            + "remaining=" + nextOffsets);
                }
                ConsumerRecords<String, OrderOffsetSeqBatch> records =
                        consumer.poll(Duration.ofMillis(200));
                for (ConsumerRecord<String, OrderOffsetSeqBatch> record : records) {
                    OrderOffsetSeqBatch batch = record.value();
                    if (batch != null) {
                        for (OrderOffsetSeq entry : batch.getMsgList()) {
                            if (entry == null) {
                                continue;
                            }
                            offsets.merge(entry.topic(), entry.partition(), entry.offset());
                        }
                    }
                    TopicPartition partition =
                            new TopicPartition(record.topic(), record.partition());
                    long next = record.offset() + 1L;
                    nextOffsets.put(partition, next);
                    if (rowPartition < 0 || record.partition() == rowPartition) {
                        lastRead = Math.max(lastRead, record.offset());
                    }
                    Long end = ends.get(partition);
                    if (end != null && next >= end) {
                        nextOffsets.remove(partition);
                    }
                }
            }
            return lastRead;
        }
    }

    private List<TopicPartition> partitionsOf(
            KafkaConsumer<?, ?> consumer, String topic) {
        long deadline = System.nanoTime()
                + TimeUnit.MILLISECONDS.toNanos(properties.adminTimeoutMs());
        while (true) {
            List<PartitionInfo> infos = consumer.partitionsFor(topic);
            if (infos != null && !infos.isEmpty()) {
                List<TopicPartition> partitions = new ArrayList<>(infos.size());
                for (PartitionInfo info : infos) {
                    partitions.add(new TopicPartition(info.topic(), info.partition()));
                }
                return partitions;
            }
            if (System.nanoTime() >= deadline) {
                throw new SnapshotRecoveryException(
                        "order offset-seq topic not found: " + topic);
            }
            sleep(1_000L);
        }
    }

    private long endOffset(String topic, int partition) {
        TopicPartition topicPartition = new TopicPartition(topic, partition);
        try {
            return adminClient.listOffsets(Map.of(topicPartition, OffsetSpec.latest()))
                    .all()
                    .get(properties.adminTimeoutMs(), TimeUnit.MILLISECONDS)
                    .get(topicPartition)
                    .offset();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new SnapshotRecoveryException(
                    "interrupted while reading order offset-seq end offset");
        } catch (ExecutionException | TimeoutException e) {
            throw new SnapshotRecoveryException(
                    "failed to read order offset-seq end offset: " + topicPartition, e);
        }
    }

    private String groupKey(String topic, String commandTopic, String cancelTopic) {
        if (commandTopic.equals(topic)) {
            return ORDER_GROUP_KEY;
        }
        if (cancelTopic.equals(topic)) {
            return ORDER_CANCEL_GROUP_KEY;
        }
        return null;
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
        return Math.max(1L, remaining);
    }

    private static void sleep(long millis) {
        try {
            Thread.sleep(Math.max(1L, millis));
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new SnapshotRecoveryException(
                    "interrupted while waiting for order offset-seq catch-up");
        }
    }
}
