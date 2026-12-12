package com.exchange.marketdata.kafka;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.Properties;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.junit.jupiter.api.Test;

class MarketDataPublisherTest {

    @Test
    void producerPropertiesUseIdempotenceAndAcksAll() {
        Properties properties = MarketDataPublisher.producerProperties("localhost:9092", "marketdata-test");
        assertThat(properties.getProperty(ProducerConfig.ACKS_CONFIG)).isEqualTo("all");
        assertThat(properties.getProperty(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG)).isEqualTo("true");
        assertThat(properties.getProperty(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG)).isEqualTo("localhost:9092");
    }

    @Test
    void topicNamesFollowProjectNamespace() {
        assertThat(MarketDataPublisher.TRADE_FILLS).isEqualTo("mftp.trade.fills");
        assertThat(MarketDataPublisher.ORDER_EVENTS).isEqualTo("mftp.order.events");
        assertThat(MarketDataPublisher.MARKETDATA_DEPTH).isEqualTo("mftp.marketdata.depth");
        assertThat(MarketDataPublisher.AUDIT_OPERATIONS).isEqualTo("mftp.audit.operations");
    }

    @Test
    void disabledPublisherDoesNotCreateProducerAndRejectsForeignTopic() {
        try (MarketDataPublisher publisher = MarketDataPublisher.create(false, "localhost:9092", "test")) {
            assertThat(publisher.enabled()).isFalse();
            assertThat(publisher.publish(MarketDataPublisher.TRADE_FILLS, "k", new byte[] {1})).isFalse();
            assertThatThrownBy(() -> publisher.publish("other.topic", "k", new byte[] {1}))
                    .isInstanceOf(IllegalArgumentException.class);
        }
    }
}