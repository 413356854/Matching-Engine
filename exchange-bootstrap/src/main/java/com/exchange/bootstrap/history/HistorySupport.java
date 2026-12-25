package com.exchange.bootstrap.history;

import com.exchange.common.history.HistorySink;
import com.exchange.history.HistoryArchiveConfig;
import com.exchange.history.KafkaHistoryConfig;
import com.exchange.history.KafkaHistorySink;
import com.exchange.history.QuestDbConfig;
import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.lang.System.Logger;
import java.lang.System.Logger.Level;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Properties;

/**
 * 历史事件出口装配：读取 {@code config/history.properties}（可用 {@code -Dhistory.*} 覆盖），
 * 未启用（{@code history.enabled=false}）时返回零开销的 {@link HistorySink#NOOP}。
 *
 * <p>被拒委托等通用历史事件写入 Kafka topic（默认 {@code mftp.history.events}），
 * 不在本进程直接写 QuestDB；委托终态、成交与账户资金流水均走各自的专用 Aeron 队列，
 * 由 history 服务经 Archive 回放落库并推进 checkpoint。</p>
 */
public final class HistorySupport {

    private static final Logger LOG = System.getLogger(HistorySupport.class.getName());

    private HistorySupport() {
    }

    private static Properties properties() {
        Properties properties = new Properties();
        Path file = Path.of("config", "history.properties");
        if (Files.isRegularFile(file)) {
            try (InputStream in = Files.newInputStream(file)) {
                properties.load(in);
            } catch (IOException e) {
                throw new UncheckedIOException("failed to load " + file, e);
            }
        }
        for (String key : System.getProperties().stringPropertyNames()) {
            if (key.startsWith("history.")) {
                properties.setProperty(key, System.getProperty(key));
            }
        }
        return properties;
    }

    public static QuestDbConfig config() {
        return QuestDbConfig.from(properties());
    }

    /** history 服务内嵌 Aeron Archive 的配置（archive 目录、控制通道、回放通道等）。 */
    public static HistoryArchiveConfig archiveConfig() {
        return HistoryArchiveConfig.from(properties());
    }

    public static HistorySink create() {
        KafkaHistoryConfig kafkaConfig = KafkaHistoryConfig.from(properties());
        if (!kafkaConfig.enabled()) {
            return HistorySink.NOOP;
        }
        LOG.log(Level.INFO, "history events will be published to kafka: topic={0} bootstrap={1}",
                kafkaConfig.topic(), kafkaConfig.bootstrapServers());
        return new KafkaHistorySink(kafkaConfig);
    }
}
