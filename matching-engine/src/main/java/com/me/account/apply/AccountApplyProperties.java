package com.me.account.apply;

import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;

/**
 * 账户 freeze / settle 的 Disruptor 并行 apply 配置（{@code app.account.apply.*}）。
 *
 * <p>每个账户 slot 一个 ring，ring 深度 == 同时在途批次数上限。poller 在
 * {@code accountLock} 内分配 opSeq 并把一批拆成 8 个子包发布，8 个固定 handler
 * 线程并行 apply；最后一个完成的子包在 handler 线程内聚合并发出。
 *
 * @param enabled           是否启用并行 apply；false 时走原有串行路径（回放/测试）
 * @param ringSize          每个 slot ring 的槽位数（2 的幂）
 * @param inFlightLimit     同时在途批次数上限（2 的幂，<= ringSize）；也是结果槽数组长度
 * @param quiesceTimeoutMs  充值/停机的排空等待上限
 */
@ConfigurationProperties("app.account.apply")
public record AccountApplyProperties(
        @DefaultValue("true") boolean enabled,
        @DefaultValue("64") int ringSize,
        @DefaultValue("64") int inFlightLimit,
        @DefaultValue("60000") long quiesceTimeoutMs) {

    public AccountApplyProperties {
        if (ringSize < 2 || Integer.bitCount(ringSize) != 1) {
            throw new IllegalArgumentException(
                    "app.account.apply.ring-size must be a power of two >= 2: " + ringSize);
        }
        if (inFlightLimit < 1 || Integer.bitCount(inFlightLimit) != 1) {
            throw new IllegalArgumentException(
                    "app.account.apply.in-flight-limit must be a power of two: " + inFlightLimit);
        }
        if (inFlightLimit > ringSize) {
            throw new IllegalArgumentException(
                    "app.account.apply.in-flight-limit must be <= ring-size: limit="
                            + inFlightLimit + ", ringSize=" + ringSize);
        }
        if (quiesceTimeoutMs <= 0L) {
            throw new IllegalArgumentException(
                    "app.account.apply.quiesce-timeout-ms must be positive: " + quiesceTimeoutMs);
        }
    }
}
