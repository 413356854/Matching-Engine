package com.me.admin.vo;

import com.me.admin.schedule.SnapshotAutoBackupStatus;

/**
 * 管理端自动备份定时任务状态。
 */
public record AdminSnapshotScheduleView(
        boolean success,
        String reason,
        SnapshotAutoBackupStatus schedule) {

    public static AdminSnapshotScheduleView success(SnapshotAutoBackupStatus schedule) {
        return new AdminSnapshotScheduleView(true, null, schedule);
    }

    public static AdminSnapshotScheduleView rejected(String reason) {
        return new AdminSnapshotScheduleView(false, reason, null);
    }
}
