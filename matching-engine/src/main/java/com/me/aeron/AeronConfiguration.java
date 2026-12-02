package com.me.aeron;

import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/**
 * Aeron 基础设施装配。
 *
 * <p>{@link AeronProperties} 和 {@link AeronCodec} 始终存在；media driver 由本进程启动
 * （{@code app.aeron.embedded-driver=true}）或连接已有 driver。
 */
@Configuration(proxyBeanMethods = false)
@EnableConfigurationProperties(AeronProperties.class)
public class AeronConfiguration {

    @Bean
    public AeronMediaDriver aeronMediaDriver(AeronProperties properties) {
        return new AeronMediaDriver(properties);
    }
}
