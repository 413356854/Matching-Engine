package com.me.aeron;

import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.DependsOn;

/**
 * Aeron 基础设施装配。
 *
 * <p>media driver（seq.aeron）归 seq 模块：
 * <ul>
 *   <li>单 jar 演示 / 内嵌 seq：{@link SeqAeronHost}（phase 54）在本进程启动 driver；</li>
 *   <li>独立部署：driver 由 seq 进程的 {@code SeqServerMain} 托管，本进程设置
 *       {@code app.aeron.embedded-driver=false}，{@link AeronMediaDriver} 只做客户端连接。</li>
 * </ul>
 * 两种形态下业务模块都只通过 {@link AeronMediaDriver#aeron()} 使用 Aeron。
 */
@Configuration(proxyBeanMethods = false)
@EnableConfigurationProperties(AeronProperties.class)
public class AeronConfiguration {

    /** seq.aeron driver 宿主：内嵌模式启动 driver，独立模式空转。phase 早于客户端连接。 */
    @Bean
    public SeqAeronHost seqAeronHost(AeronProperties properties) {
        return new SeqAeronHost(properties);
    }

    /**
     * Aeron 客户端连接（不再 launch driver）。
     *
     * <p>必须依赖 {@code seqAeronHost}：phase 10 的 {@code SnapshotRecoveryService} 会通过
     * 依赖链把本 bean 提前拉起（lifecycle 启动先处理依赖，再按 phase），此时 phase 54
     * 的 host 还没启动；没有这条依赖，内嵌模式会在 driver 未就绪时连接失败。
     */
    @Bean
    @DependsOn("seqAeronHost")
    public AeronMediaDriver aeronMediaDriver(AeronProperties properties) {
        return new AeronMediaDriver(properties);
    }
}
