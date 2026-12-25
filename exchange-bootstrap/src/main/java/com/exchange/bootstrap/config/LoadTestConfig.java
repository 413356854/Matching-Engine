package com.exchange.bootstrap.config;

import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Properties;

/**
 * 压测配置：读取 {@code config/loadtest.properties}，可用 {@code -Dloadtest.*} 覆盖。
 *
 * <p>目前“主链压测”开关只由 history 服务读取，用于跳过 QuestDB {@code order_history} 的
 * insert，避免历史库写成为压测瓶颈。OrderService 等其它业务代码不再根据该开关走不同分支；
 * 标准压测脚本另外传入 {@code -Dhistory.enabled=false} 关闭 Kafka 历史事件发布。</p>
 */
public final class LoadTestConfig {

    public static final String MAINCHAIN_ENABLED = "loadtest.mainchain.enabled";

    private final Properties properties;

    private LoadTestConfig(Properties properties) {
        this.properties = properties;
    }

    public static LoadTestConfig load() {
        Properties properties = new Properties();
        Path file = Path.of("config", "loadtest.properties");
        if (Files.isRegularFile(file)) {
            try (InputStream in = Files.newInputStream(file)) {
                properties.load(in);
            } catch (IOException e) {
                throw new UncheckedIOException("failed to load " + file, e);
            }
        }
        for (String key : System.getProperties().stringPropertyNames()) {
            if (key.startsWith("loadtest.")) {
                properties.setProperty(key, System.getProperty(key));
            }
        }
        return new LoadTestConfig(properties);
    }

    public boolean mainchainEnabled() {
        return Boolean.parseBoolean(get(MAINCHAIN_ENABLED, "false"));
    }

    public int targetRate() {
        return intValue("loadtest.target-rate", 10_000);
    }

    public int durationSeconds() {
        return intValue("loadtest.duration-seconds", 100);
    }

    public int connections() {
        return intValue("loadtest.connections", 128);
    }

    public long btcPrice() {
        return longValue("loadtest.btc-price", 100L);
    }

    public long ethPrice() {
        return longValue("loadtest.eth-price", 20L);
    }

    public int batchTestRate() {
        return intValue("loadtest.batchtest.rate", 100_000);
    }

    public int batchTestDurationSeconds() {
        return intValue("loadtest.batchtest.duration-seconds", 120);
    }

    public int batchTestPerUserRate() {
        return intValue("loadtest.batchtest.per-user-rate", 12_500);
    }

    public int batchTestBatchSize() {
        return intValue("loadtest.batchtest.batch-size", 12_500);
    }

    public double batchTestBtcShare() {
        return doubleValue("loadtest.batchtest.btc-share", 0.5);
    }

    public double batchTestBuyShare() {
        return doubleValue("loadtest.batchtest.buy-share", 0.5);
    }

    public String get(String key, String defaultValue) {
        String value = properties.getProperty(key);
        return value == null || value.isBlank() ? defaultValue : value.trim();
    }

    private int intValue(String key, int defaultValue) {
        try {
            return Integer.parseInt(get(key, Integer.toString(defaultValue)));
        } catch (NumberFormatException e) {
            return defaultValue;
        }
    }

    private long longValue(String key, long defaultValue) {
        try {
            return Long.parseLong(get(key, Long.toString(defaultValue)));
        } catch (NumberFormatException e) {
            return defaultValue;
        }
    }

    private double doubleValue(String key, double defaultValue) {
        try {
            return Double.parseDouble(get(key, Double.toString(defaultValue)));
        } catch (NumberFormatException e) {
            return defaultValue;
        }
    }
}
