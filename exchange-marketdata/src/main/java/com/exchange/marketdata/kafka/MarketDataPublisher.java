package com.exchange.marketdata.kafka;

import com.exchange.common.kafka.KafkaTopics;
import java.time.Duration;
import java.util.Properties;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringSerializer;

/**
 * Market-data Kafka publisher (idempotent producer, acks=all).
 * Core module: depends on kafka-clients only, never Spring.
 */
public final class MarketDataPublisher implements AutoCloseable {

    public static final String TRADE_FILLS = KafkaTopics.defaults().tradeFills();
    public static final String ORDER_EVENTS = KafkaTopics.defaults().orderEvents();
    public static final String MARKETDATA_DEPTH = KafkaTopics.defaults().marketdataDepth();
    public static final String AUDIT_OPERATIONS = KafkaTopics.defaults().auditOperations();

    private final KafkaTopics topics;
    private final KafkaProducer<String, byte[]> producer;
    private final boolean enabled;

    private MarketDataPublisher(boolean enabled, KafkaTopics topics, KafkaProducer<String, byte[]> producer) {
        this.enabled = enabled;
        this.topics = topics;
        this.producer = producer;
    }

    public static MarketDataPublisher create(
            boolean enabled, String bootstrapServers, String clientId) {
        KafkaTopics topics = KafkaTopics.defaults();
        if (!enabled) {
            return new MarketDataPublisher(false, topics, null);
        }
        Properties properties = producerProperties(bootstrapServers, clientId);
        return new MarketDataPublisher(
                true, topics, new KafkaProducer<>(properties));
    }

    public static Properties producerProperties(String bootstrapServers, String clientId) {
        Properties properties = new Properties();
        properties.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        properties.put(ProducerConfig.CLIENT_ID_CONFIG, clientId);
        properties.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        properties.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
        properties.put(ProducerConfig.ACKS_CONFIG, "all");
        properties.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, "true");
        properties.put(ProducerConfig.RETRIES_CONFIG, Integer.toString(Integer.MAX_VALUE));
        properties.put(ProducerConfig.MAX_IN_FLIGHT_REQUESTS_PER_CONNECTION, "5");
        properties.put(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, "120000");
        properties.put(ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, "30000");
        properties.put(ProducerConfig.LINGER_MS_CONFIG, "5");
        return properties;
    }

    /** @return false when publishing is disabled; throws for topics outside the project namespace. */
    public boolean publish(String topic, String key, byte[] payload) {
        topics.validate(topic);
        if (!enabled) {
            return false;
        }
        producer.send(new ProducerRecord<>(topic, key, payload), (metadata, exception) -> {
            if (exception != null) {
                System.getLogger(MarketDataPublisher.class.getName()).log(
                        System.Logger.Level.ERROR, "marketdata publish failed topic=" + topic, exception);
            }
        });
        return true;
    }

    public boolean enabled() {
        return enabled;
    }

    public void flush() {
        if (enabled) {
            producer.flush();
        }
    }

    @Override
    public void close() {
        if (enabled) {
            producer.close(Duration.ofSeconds(5));
        }
    }
}