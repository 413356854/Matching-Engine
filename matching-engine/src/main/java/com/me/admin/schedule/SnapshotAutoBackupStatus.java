package com.me.admin.schedule;

/**
 * 自动备份定时任务的管理端状态快照。
 *
 * <p>时间字段都是 ISO-8601 UTC 字符串（与快照 / 恢复接口保持一致），未发生过时为
 * {@code null}。{@code lastOutcome} 取值 {@code SUCCESS} / {@code FAILED} /
 * {@code SKIPPED}：{@code SKIPPED} 表示本次触发时已有快照在执行，或引擎仍在恢复，
 * 属于正常的“跳过”而不是失败。
 *
 * <p>调度状态只保存在进程内存，重启后重新计数；快照记录本身仍在 MySQL
 * {@code snapshot_backup} 中持久化。
 */
public record SnapshotAutoBackupStatus(
        /** 配置是否启用（app.snapshot.schedule.enabled）。 */
        boolean enabled,
        /** 调度线程是否已启动。 */
        boolean running,
        /** 当前是否正在执行一次自动备份。 */
        boolean backupRunning,
        long intervalSeconds,
        long initialDelaySeconds,
        /** 已触发的自动备份次数（包含成功 / 失败 / 跳过）。 */
        long runCount,
        /** 下一次自动备份时间。 */
        String nextRunAt,
        String lastStartedAt,
        String lastFinishedAt,
        String lastOutcome,
        Long lastBackupId,
        Long lastDurationMillis,
        String lastError) {
}
