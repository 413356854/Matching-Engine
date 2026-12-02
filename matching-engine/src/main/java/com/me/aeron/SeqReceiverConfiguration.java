package com.me.aeron;

import com.me.metrics.QueueBacklogStats;
import java.nio.file.Path;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/**
 * 演示版内嵌序列号模块装配（同一进程 / 同一 jar）；生产由
 * {@code SeqReceiverMain} 独立部署，业务侧通信方式不变。
 */
@Configuration(proxyBeanMethods = false)
@ConditionalOnProperty(name = "app.seq-receiver.enabled", havingValue = "true",
        matchIfMissing = true)
public class SeqReceiverConfiguration {

    @Bean
    public SeqReceiverLifecycle seqReceiverLifecycle(
            AeronMediaDriver mediaDriver,
            AeronProperties properties,
            QueueBacklogStats queues,
            @Value("${app.seq-receiver.dir:./seq-receiver-wal}") String dir) {
        return new SeqReceiverLifecycle(mediaDriver, properties, Path.of(dir), queues);
    }
}
