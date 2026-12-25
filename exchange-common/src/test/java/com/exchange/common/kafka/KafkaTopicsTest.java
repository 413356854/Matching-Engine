package com.exchange.common.kafka;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import org.junit.jupiter.api.Test;

class KafkaTopicsTest {

    private final KafkaTopics topics = KafkaTopics.defaults();

    @Test
    void buildsModuleScopedTopicNames() {
        assertThat(topics.accountFunds()).isEqualTo("mftp.account.funds");
        assertThat(topics.orderEvents()).isEqualTo("mftp.order.events");
        assertThat(topics.tradeFills()).isEqualTo("mftp.trade.fills");
        assertThat(topics.marketdataDepth()).isEqualTo("mftp.marketdata.depth");
        assertThat(topics.auditOperations()).isEqualTo("mftp.audit.operations");
        assertThat(topics.historyEvents()).isEqualTo("mftp.history.events");
        assertThat(topics.adminDlq()).isEqualTo("mftp.admin.dlq");
        assertThat(topics.group("admin", "audit", 1)).isEqualTo("mftp.admin.audit.v1");
    }

    @Test
    void validatesProjectNamespace() {
        topics.validate("mftp.account.funds");
        topics.validate("mftp.trade.fills.v2");

        assertThatThrownBy(() -> topics.validate("mftp_trades"))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> topics.validate("mftp.unknown.funds"))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> topics.validate("mftp.account.Funds"))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> topics.validate("mftp.account.funds_x"))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> topics.validate("me.order.events"))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void rejectsInvalidRootPrefix() {
        assertThatThrownBy(() -> new KafkaTopics("mftp"))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new KafkaTopics("Mftp."))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> topics.topic("unknown", "x"))
                .isInstanceOf(IllegalArgumentException.class);
    }
}
