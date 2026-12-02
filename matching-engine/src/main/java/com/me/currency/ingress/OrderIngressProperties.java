package com.me.currency.ingress;

import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;

/**
 * 下单命令入口（Disruptor）配置。
 *
 * @param ringSize        ring 槽位数，必须是 2 的幂；HTTP 线程非阻塞入队，满时返回 503
 * @param batchSize       单个 symbol 的待发送订单达到该数量后立即 flush 整个 map
 * @param flushIntervalMs 聚合时间窗口：定时 tick 到达时 flush 整个 map
 * @param publishEnabled  是否把聚合后的批次发送到 Kafka；false 时只 drain ring，
 *                        用于隔离测试 WS → Aeron → 币币 → ring 这一段
 * @param sendRetries     同步入队失败后的重试次数（不含首次）；0 表示不重试
 * @param sendRetryBackoffMs 每次重试前的等待时间（ms）
 */
@ConfigurationProperties("app.currency.ingress")
public record OrderIngressProperties(
        @DefaultValue("131072") int ringSize,
        @DefaultValue("2000") int batchSize,
        @DefaultValue("50") long flushIntervalMs,
        @DefaultValue("true") boolean publishEnabled,
        @DefaultValue("2") int sendRetries,
        @DefaultValue("50") long sendRetryBackoffMs) {

    public OrderIngressProperties {
        if (ringSize <= 0 || Integer.bitCount(ringSize) != 1) {
            throw new IllegalArgumentException(
                    "app.currency.ingress.ring-size must be a positive power of two: "
                            + ringSize);
        }
        if (batchSize <= 0) {
            throw new IllegalArgumentException(
                    "app.currency.ingress.batch-size must be positive: " + batchSize);
        }
        if (flushIntervalMs <= 0) {
            throw new IllegalArgumentException(
                    "app.currency.ingress.flush-interval-ms must be positive: "
                            + flushIntervalMs);
        }
        if (sendRetries < 0) {
            throw new IllegalArgumentException(
                    "app.currency.ingress.send-retries must not be negative: " + sendRetries);
        }
        if (sendRetryBackoffMs < 0) {
            throw new IllegalArgumentException(
                    "app.currency.ingress.send-retry-backoff-ms must not be negative: "
                            + sendRetryBackoffMs);
        }
    }
}
