package com.me.kafka;

import java.util.Properties;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.springframework.stereotype.Component;

import static org.apache.kafka.clients.consumer.ConsumerConfig.ALLOW_AUTO_CREATE_TOPICS_CONFIG;
import static org.apache.kafka.clients.consumer.ConsumerConfig.AUTO_OFFSET_RESET_CONFIG;
import static org.apache.kafka.clients.consumer.ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG;
import static org.apache.kafka.clients.consumer.ConsumerConfig.CLIENT_ID_CONFIG;
import static org.apache.kafka.clients.consumer.ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG;
import static org.apache.kafka.clients.consumer.ConsumerConfig.FETCH_MAX_WAIT_MS_CONFIG;
import static org.apache.kafka.clients.consumer.ConsumerConfig.FETCH_MIN_BYTES_CONFIG;
import static org.apache.kafka.clients.consumer.ConsumerConfig.GROUP_ID_CONFIG;
import static org.apache.kafka.clients.consumer.ConsumerConfig.ISOLATION_LEVEL_CONFIG;
import static org.apache.kafka.clients.consumer.ConsumerConfig.MAX_POLL_INTERVAL_MS_CONFIG;
import static org.apache.kafka.clients.consumer.ConsumerConfig.MAX_POLL_RECORDS_CONFIG;
import static org.apache.kafka.clients.consumer.ConsumerConfig.SESSION_TIMEOUT_MS_CONFIG;
import static org.apache.kafka.clients.producer.ProducerConfig.ACKS_CONFIG;
import static org.apache.kafka.clients.producer.ProducerConfig.BATCH_SIZE_CONFIG;
import static org.apache.kafka.clients.producer.ProducerConfig.BUFFER_MEMORY_CONFIG;
import static org.apache.kafka.clients.producer.ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG;
import static org.apache.kafka.clients.producer.ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG;
import static org.apache.kafka.clients.producer.ProducerConfig.LINGER_MS_CONFIG;
import static org.apache.kafka.clients.producer.ProducerConfig.MAX_BLOCK_MS_CONFIG;

/**
 * 按应用配置创建裸 {@link KafkaConsumer} / {@link KafkaProducer}。
 *
 * <p>producer 全部为幂等、非事务 producer（{@code acks=all + enable.idempotence}）；
 * consumer 的 {@code allow.auto.create.topics=false}，避免 broker 以默认 1 分区自动建 topic。
 */
@Component
public class KafkaClientFactory {

    private final KafkaClientProperties properties;

    public KafkaClientFactory(KafkaClientProperties properties) {
        this.properties = properties;
    }

    /**
     * 创建幂等、非事务 producer（committer / 审计 stage / REST 下单统一使用）。
     *
     * <p>没有 {@code transactional.id}，不做 {@code initTransactions} / {@code beginTransaction}；
     * 依靠 {@code enable.idempotence=true} + {@code acks=all} 保证单 producer 会话内的重试幂等。
     */
    public KafkaProducer<String, Object> createIdempotentProducer(String role, int index) {
        return createIdempotentProducer(role, index,
                properties.producer().lingerMs(), properties.producer().batchSizeBytes());
    }

    /**
     * 幂等、非事务 producer，并覆盖 linger / batch.size（REST 下单入口与模块 committer 使用）。
     */
    public KafkaProducer<String, Object> createIdempotentProducer(
            String role, int index, long lingerMs, int batchSizeBytes) {
        return createIdempotentProducer(role, index, lingerMs, batchSizeBytes, -1L);
    }

    private KafkaProducer<String, Object> createIdempotentProducer(
            String role, int index, long lingerMs, int batchSizeBytes, long bufferMemoryBytes) {
        Properties props = producerProperties(role, index);
        props.put(LINGER_MS_CONFIG, lingerMs);
        props.put(BATCH_SIZE_CONFIG, batchSizeBytes);
        if (bufferMemoryBytes > 0L) {
            props.put(BUFFER_MEMORY_CONFIG, bufferMemoryBytes);
        }
        return new KafkaProducer<>(props,
                new StringSerializer(), new KafkaForySerializer(KafkaFory.newFory()));
    }

    /**
     * 下单入口同款配置：{@code app.kafka.rest-producer-linger-ms} /
     * {@code rest-producer-batch-size-bytes} 覆盖全局 linger / batch.size。
     *
     * <p>REST 下单与模块 committer 共用，由客户端按 linger 攒批；committer 不再显式
     * {@code flush}、不等待 broker ack，异步失败只在回调里记录。
     */
    public KafkaProducer<String, Object> createOrderIngressProducer(String role, int index) {
        return createIdempotentProducer(role, index,
                properties.restProducerLingerMs(), properties.restProducerBatchSizeBytes());
    }

    /**
     * 模块 committer 专用 producer：linger / batch.size 与下单入口一致，但使用
     * {@code app.kafka.commit-producer-buffer-memory-bytes} 覆盖 {@code buffer.memory}。
     *
     * <p>撮合输出是持续高速流；32MiB 默认缓冲在 broker 停顿超过约 1s 时就会耗尽。
     * 独立缓冲避免为了 REST 入口的小请求把 32 个池化 producer 也放大。
     */
    public KafkaProducer<String, Object> createCommitProducer(String role, int index) {
        return createIdempotentProducer(role, index,
                properties.restProducerLingerMs(), properties.restProducerBatchSizeBytes(),
                properties.commitProducerBufferMemoryBytes());
    }

    private Properties producerProperties(String role, int index) {
        Properties props = new Properties();
        props.put(BOOTSTRAP_SERVERS_CONFIG, properties.bootstrapServers());
        props.put(CLIENT_ID_CONFIG, role + "-" + properties.instanceId() + "-" + index);
        props.put(ACKS_CONFIG, properties.producer().acks());
        props.put(ENABLE_IDEMPOTENCE_CONFIG, properties.producer().enableIdempotence());
        props.put(MAX_BLOCK_MS_CONFIG, properties.producer().maxBlockMs());
        props.put(DELIVERY_TIMEOUT_MS_CONFIG, properties.producer().deliveryTimeoutMs());
        props.put(LINGER_MS_CONFIG, properties.producer().lingerMs());
        props.put(BATCH_SIZE_CONFIG, properties.producer().batchSizeBytes());
        return props;
    }

    /**
     * 创建一条消费链路的 consumer；value 反序列化为固定目标类型。
     */
    public <T> KafkaConsumer<String, T> createConsumer(String name, String group, Class<T> type) {
        return createConsumer(name, group, type, properties.consumer().maxPollRecords());
    }

    /**
     * 创建一条消费链路的 consumer，并覆盖全局 {@code max.poll.records}。
     *
     * <p>批量 topic 的一条 record 内含 {@code msgList}，用更小的 poll 上限限制
     * 每次事务处理的批量消息条数。
     */
    public <T> KafkaConsumer<String, T> createConsumer(
            String name, String group, Class<T> type, int maxPollRecords) {
        return createConsumer(name, group, type, maxPollRecords,
                properties.consumer().fetchMaxWaitMs());
    }

    /**
     * 创建一条消费链路的 consumer，同时覆盖 {@code max.poll.records} 与
     * {@code fetch.max.wait.ms}。
     *
     * <p>资金流水这类批量归档 stage 可以拉大 poll 批次、延长 fetch 等待，用更大的
     * 单批减少 QWP ack 与 Kafka commit 的固定开销；其他 stage 保持默认低延迟。
     */
    public <T> KafkaConsumer<String, T> createConsumer(
            String name, String group, Class<T> type, int maxPollRecords, int fetchMaxWaitMs) {
        if (maxPollRecords < 1) {
            throw new IllegalArgumentException("max.poll.records must be >= 1: " + maxPollRecords);
        }
        KafkaClientProperties.Consumer consumer = properties.consumer();
        Properties props = new Properties();
        props.put(BOOTSTRAP_SERVERS_CONFIG, properties.bootstrapServers());
        props.put(CLIENT_ID_CONFIG, name + "-" + group + "-" + properties.instanceId());
        props.put(GROUP_ID_CONFIG, group);
        props.put(ENABLE_AUTO_COMMIT_CONFIG, consumer.enableAutoCommit());
        props.put(ISOLATION_LEVEL_CONFIG, consumer.isolationLevel());
        props.put(AUTO_OFFSET_RESET_CONFIG, consumer.autoOffsetReset());
        props.put(ALLOW_AUTO_CREATE_TOPICS_CONFIG, consumer.allowAutoCreateTopics());
        props.put(MAX_POLL_RECORDS_CONFIG, maxPollRecords);
        props.put(FETCH_MAX_WAIT_MS_CONFIG, fetchMaxWaitMs);
        props.put(FETCH_MIN_BYTES_CONFIG, consumer.fetchMinSizeBytes());
        props.put(MAX_POLL_INTERVAL_MS_CONFIG, consumer.maxPollIntervalMs());
        props.put(SESSION_TIMEOUT_MS_CONFIG, consumer.sessionTimeoutMs());
        return new KafkaConsumer<>(props,
                new StringDeserializer(),
                new KafkaForyDeserializer<>(KafkaFory.newFory(), type));
    }
}
