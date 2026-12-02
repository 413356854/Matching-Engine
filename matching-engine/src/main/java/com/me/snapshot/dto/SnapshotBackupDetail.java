package com.me.snapshot.dto;

import java.util.List;

/**
 * 快照详情：记录 + 委托三条状态机输入 topic 的逐分区恢复 offset。
 *
 * <p>账户的冻结 / 清算已走 Aeron，不再记录账户 Kafka offset。
 */
public record SnapshotBackupDetail(
        SnapshotBackupRecord backup,
        List<SnapshotBackupOffsetRecord> offsets) {

    public SnapshotBackupDetail {
        offsets = offsets == null ? List.of() : List.copyOf(offsets);
    }
}
