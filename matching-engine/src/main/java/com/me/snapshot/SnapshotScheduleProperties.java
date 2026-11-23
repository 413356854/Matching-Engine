package com.me.snapshot;

import java.time.Duration;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;

/**
 * 定时自动备份配置（admin 模块的调度器读取）。
 *
 * <p>默认每 8 小时执行一次完整快照。{@code initialDelay} 从 Spring 启动完成、
 * 快照恢复与 consumer 都就绪后开始计时，避免启动阶段与恢复 / 消费初始化争抢入口锁。
 *
 * <p>间隔非法（null / 0 / 负数）时回退到默认值，而不是让进程启动失败；这与
 * {@link SnapshotProperties} 的容错风格一致。
 */
@ConfigurationProperties("app.snapshot.schedule")
public record SnapshotScheduleProperties(
        /** 是否启用定时自动备份；false 时只保留管理端「立即备份」。 */
        @DefaultValue("true") boolean enabled,
        /** 两次自动备份的间隔，默认 8 小时；支持 8h / 30m / PT8H 写法。 */
        @DefaultValue("8h") Duration interval,
        /** 启动后首次自动备份的延迟，默认 1 分钟。 */
        @DefaultValue("1m") Duration initialDelay) {

    private static final Duration DEFAULT_INTERVAL = Duration.ofHours(8);
    private static final Duration DEFAULT_INITIAL_DELAY = Duration.ofMinutes(1);

    public SnapshotScheduleProperties {
        if (interval == null || interval.isZero() || interval.isNegative()) {
            interval = DEFAULT_INTERVAL;
        }
        if (initialDelay == null || initialDelay.isNegative()) {
            initialDelay = DEFAULT_INITIAL_DELAY;
        }
    }
}
