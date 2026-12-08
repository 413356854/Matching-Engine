package com.me.snapshot;

import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;

/**
 * 启动恢复配置：加载快照，再由序列号 WAL 回放快照切点之后的输入。
 *
 * <p>默认关闭，保持“空状态启动”的既有行为；开启后恢复失败会阻止 consumer 启动。
 */
@ConfigurationProperties("app.snapshot.recovery")
public record SnapshotRecoveryProperties(
        /** 是否在启动阶段执行快照恢复。 */
        @DefaultValue("false") boolean enabled,
        /** 指定 snapshot_backup.id；0 表示按 tb_offset_seq 水位选择最新可用快照。 */
        @DefaultValue("0") long backupId,
        /** 非空时直接读取该文件，优先于 backupId，用于 MySQL 元数据丢失的灾备场景。 */
        @DefaultValue("") String file,
        /** 开启恢复但找不到可用快照时是否阻止启动。 */
        @DefaultValue("true") boolean failIfMissing,
        /** 单次抓取原始输入记录的 Kafka 超时。 */
        @DefaultValue("60000") long fetchTimeoutMs,
        /** 修改消费组 offset 的超时（含旧成员过期等待）。 */
        @DefaultValue("60000") long offsetTimeoutMs,
        /** Kafka admin 单次请求超时。 */
        @DefaultValue("30000") long adminTimeoutMs,
        /** 等待 admin offset-seq consumer 追上 topic 尾部的时长；0 表示不等待。 */
        @DefaultValue("5000") long offsetSeqWaitMs,
        /** 恢复线程自己读取 offset-seq gap 的超时。 */
        @DefaultValue("60000") long offsetSeqReadTimeoutMs) {

    public SnapshotRecoveryProperties {
        file = file == null ? "" : file.strip();
        fetchTimeoutMs = Math.max(1L, fetchTimeoutMs);
        offsetTimeoutMs = Math.max(1L, offsetTimeoutMs);
        adminTimeoutMs = Math.max(1L, adminTimeoutMs);
        offsetSeqWaitMs = Math.max(0L, offsetSeqWaitMs);
        offsetSeqReadTimeoutMs = Math.max(1L, offsetSeqReadTimeoutMs);
    }
}
