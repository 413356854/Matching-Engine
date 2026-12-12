package com.exchange.admin.kafka;

import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.annotation.EnableKafka;

@Configuration
@EnableKafka
@ConditionalOnProperty(name = "exchange.kafka.enabled", havingValue = "true")
public class KafkaAuditConfiguration {
}