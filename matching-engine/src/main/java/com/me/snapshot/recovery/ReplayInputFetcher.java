package com.me.snapshot.recovery;

import com.me.kafka.KafkaClientFactory;
import com.me.kafka.KafkaClientProperties;
import com.me.shared.order.OrderCancelBatch;
import com.me.shared.order.OrderCommandBatch;
import com.me.snapshot.SnapshotRecoveryException;
import com.me.snapshot.SnapshotRecoveryProperties;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Component;

/**
 * 按序列号 WAL 里的 Kafka inputRef 抓取原始输入记录。
 *
 * <p>快照恢复的 WAL 回放用它按下单 / 撤单记录在 Kafka 中的位置取回原消息。所有
 * consumer 都使用 {@code assign()}（不 subscribe、不提交 offset），因此不会影响真正的
 * 消费组；isolation level 沿用全局配置（read_committed）。抓取按批次进行，内存只保留
 * 当前批次需要的记录。
 */
@Component
@ConditionalOnProperty(name = "app.kafka.enabled", havingValue = "true", matchIfMissing = true)
public class ReplayInputFetcher implements AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(ReplayInputFetcher.class);
    private static final long POLL_MILLIS = 100L;

    private final KafkaClientFactory clientFactory;
    private final KafkaClientProperties kafkaProperties;
    private final SnapshotRecoveryProperties properties;
    private final Map<String, KafkaConsumer<String, Object>> consumers = new HashMap<>();

    public ReplayInputFetcher(KafkaClientFactory clientFactory,
                              KafkaClientProperties kafkaProperties,
                              SnapshotRecoveryProperties properties) {
        this.clientFactory = clientFactory;
        this.kafkaProperties = kafkaProperties;
        this.properties = properties;
    }

    /**
     * 抓取一个重放批次引用的全部输入记录，返回顺序与 {@code mappings} 一致。
     *
     * <p>映射里已经写明每条记录的 (partition, offset)，所以这里按分区 seek 到最小
     * 需要 offset，再 poll 到全部目标 offset 都拿到。这样：
     * <ul>
     *   <li>不需要把整个尾部缓存到内存，内存只保留当前批次；</li>
     *   <li>读不到某个映射 offset（被 retention 删除）会立即失败，而不是静默跳过；</li>
     *   <li>read_committed 可能跳过 aborted / 控制记录，position 前进也算进度，
     *       不会误判超时。</li>
     * </ul>
     *
     * <p>返回的记录保持映射顺序，service 据此重新分配 seq，才能和原始运行一致。
     */
    public List<ConsumerRecord<String, ?>> fetch(String topic, List<ReplayMapping> mappings) {
        if (mappings.isEmpty()) {
            return List.of();
        }
        Map<Integer, List<Long>> offsetsByPartition = new TreeMap<>();
        for (ReplayMapping mapping : mappings) {
            offsetsByPartition.computeIfAbsent(mapping.partition(),
                    ignored -> new ArrayList<>()).add(mapping.offset());
        }
        offsetsByPartition.values().forEach(Collections::sort);

        KafkaConsumer<String, Object> consumer = consumer(topic);
        Set<TopicPartition> partitions = new HashSet<>();
        for (Integer partition : offsetsByPartition.keySet()) {
            partitions.add(new TopicPartition(topic, partition));
        }
        consumer.assign(partitions);
        for (Map.Entry<Integer, List<Long>> entry : offsetsByPartition.entrySet()) {
            consumer.seek(new TopicPartition(topic, entry.getKey()), entry.getValue().get(0));
        }

        Map<RecordPosition, ConsumerRecord<String, Object>> found = new HashMap<>();
        Map<Integer, Long> positions = new HashMap<>();
        Set<Integer> complete = new HashSet<>();
        long lastProgress = System.nanoTime();
        long timeoutNanos = TimeUnit.MILLISECONDS.toNanos(properties.fetchTimeoutMs());

        while (complete.size() < offsetsByPartition.size()) {
            ConsumerRecords<String, Object> polled =
                    consumer.poll(Duration.ofMillis(POLL_MILLIS));
            boolean progress = !polled.isEmpty();
            for (ConsumerRecord<String, Object> record : polled) {
                List<Long> needed = offsetsByPartition.get(record.partition());
                if (needed != null && Collections.binarySearch(needed, record.offset()) >= 0) {
                    found.put(new RecordPosition(record.partition(), record.offset()), record);
                    progress = true;
                }
            }

            for (Map.Entry<Integer, List<Long>> entry : offsetsByPartition.entrySet()) {
                int partition = entry.getKey();
                if (complete.contains(partition)) {
                    continue;
                }
                TopicPartition topicPartition = new TopicPartition(topic, partition);
                long position = consumer.position(topicPartition);
                Long previous = positions.put(partition, position);
                if (previous == null || position > previous) {
                    // read_committed 可能跳过控制 / aborted 记录，position 前进也算进度。
                    progress = true;
                }
                if (position > entry.getValue().get(entry.getValue().size() - 1)) {
                    complete.add(partition);
                }
                for (Long offset : entry.getValue()) {
                    if (offset < position
                            && !found.containsKey(new RecordPosition(partition, offset))) {
                        throw new SnapshotRecoveryException("input record is missing: topic="
                                + topic + ", partition=" + partition + ", offset=" + offset
                                + "; records were likely deleted by retention");
                    }
                }
            }

            long now = System.nanoTime();
            if (progress) {
                lastProgress = now;
            }
            if (now - lastProgress > timeoutNanos) {
                throw new SnapshotRecoveryException("timed out fetching input records from "
                        + topic + "; pending partitions=" + pending(offsetsByPartition, complete));
            }
        }

        List<ConsumerRecord<String, ?>> ordered = new ArrayList<>(mappings.size());
        for (ReplayMapping mapping : mappings) {
            ConsumerRecord<String, Object> record = found.get(
                    new RecordPosition(mapping.partition(), mapping.offset()));
            if (record == null) {
                throw new SnapshotRecoveryException("input record was not fetched: topic="
                        + topic + ", partition=" + mapping.partition()
                        + ", offset=" + mapping.offset());
            }
            ordered.add(record);
        }
        return ordered;
    }

    private static List<Integer> pending(Map<Integer, List<Long>> offsetsByPartition,
                                         Set<Integer> complete) {
        List<Integer> pending = new ArrayList<>();
        for (Integer partition : offsetsByPartition.keySet()) {
            if (!complete.contains(partition)) {
                pending.add(partition);
            }
        }
        return pending;
    }

    private KafkaConsumer<String, Object> consumer(String topic) {
        return consumers.computeIfAbsent(topic, this::createConsumer);
    }

    @SuppressWarnings({"unchecked", "rawtypes"})
    private KafkaConsumer<String, Object> createConsumer(String topic) {
        String group = "snapshot-replay-input-" + UUID.randomUUID();
        String client = "snapshot-replay-input-" + topic.replaceAll("[^A-Za-z0-9._-]", "-");
        return (KafkaConsumer) clientFactory.createConsumer(client, group, valueType(topic));
    }

    private Class<?> valueType(String topic) {
        Map<String, String> topics = kafkaProperties.topics();
        if (topic.equals(topics.get("order-commands"))) {
            return OrderCommandBatch.class;
        }
        if (topic.equals(topics.get("order-cancels"))) {
            return OrderCancelBatch.class;
        }
        throw new SnapshotRecoveryException("unsupported replay input topic: " + topic);
    }

    @Override
    public void close() {
        for (Map.Entry<String, KafkaConsumer<String, Object>> entry : consumers.entrySet()) {
            try {
                entry.getValue().close(Duration.ofSeconds(5));
            } catch (RuntimeException e) {
                log.warn("failed to close replay input consumer for {}",
                        entry.getKey(), e);
            }
        }
        consumers.clear();
    }

    private record RecordPosition(int partition, long offset) {
    }
}
