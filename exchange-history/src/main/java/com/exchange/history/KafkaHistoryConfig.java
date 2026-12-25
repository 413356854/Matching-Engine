package com.exchange.history;

import com.exchange.common.kafka.KafkaTopics;
import java.util.Properties;

/**
 * 历史事件 Kafka 出口配置。
 *
 * <p>Order 热路径（拒单等通用事件）只把历史事件写入 Kafka；成交、委托终态与账户资金流水
 * 走独立 Aeron 历史流。Topic 名称必须符合项目 {@code mftp.<module>.<name>} 命名规范。</p>
 */
public record KafkaHistoryConfig(
        boolean enabled,
        String bootstrapServers,
        String clientId,
        String topic,
        int queueCapacity) {

    public KafkaHistoryConfig {
        if (bootstrapServers == null || bootstrapServers.isBlank()) {
            bootstrapServers = "localhost:9092";
        }
        if (clientId == null || clientId.isBlank()) {
            clientId = "mftp.history.producer";
        }
        if (topic == null || topic.isBlank()) {
            topic = KafkaTopics.defaults().historyEvents();
        }
        KafkaTopics.defaults().validate(topic);
        if (queueCapacity < 1_024) {
            queueCapacity = 65_536;
        }
    }

    public static KafkaHistoryConfig from(Properties properties) {
        return new KafkaHistoryConfig(
                Boolean.parseBoolean(properties.getProperty("history.enabled", "false")),
                properties.getProperty("history.kafka.bootstrap-servers", "localhost:9092"),
                properties.getProperty("history.kafka.client-id", "mftp.history.producer"),
                properties.getProperty(
                        "history.kafka.topic", KafkaTopics.defaults().historyEvents()),
                intProperty(properties, "history.queue-capacity", 65_536));
    }

    private static int intProperty(Properties properties, String key, int defaultValue) {
        String raw = properties.getProperty(key);
        if (raw == null || raw.isBlank()) {
            return defaultValue;
        }
        try {
            return Integer.parseInt(raw.trim());
        } catch (NumberFormatException e) {
            return defaultValue;
        }
    }
}
