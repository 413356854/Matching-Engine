package com.exchange.common.backup;

/**
 * 一条内存记录备份记录：指向备份目录下的一份明文 JSON 备份文件。
 *
 * <p>Order/Account 备份模式下，备份线程把内存记录集（order 委托记录 + matching 订单簿记录、
 * account 余额记录）写成备份目录下的 {@code xxx.json}（明文 JSON，不做 encode），再通过
 * admin 接口把该备份文件路径保存到备份表。本记录同时携带该备份覆盖到的 WAL 回放位点
 * （{@code walFile}/{@code walFileIndex}/{@code walSequence}），启动恢复时读取
 * {@code backupPath} 指向的 JSON 恢复内存记录，并从备份位点继续加载后续 WAL 文件。</p>
 */
public record BackupRecord(
        BackupModule module,
        int slot,
        String backupPath,
        String walFile,
        long walFileIndex,
        long walSequence) {

    public BackupRecord {
        if (module == null) {
            throw new IllegalArgumentException("backup record module must not be null");
        }
        if (slot < 0) {
            throw new IllegalArgumentException("backup record slot must be >= 0: " + slot);
        }
        if (backupPath == null || backupPath.isBlank()) {
            throw new IllegalArgumentException("backup record backupPath must not be blank");
        }
        if (walFile == null || walFile.isBlank()) {
            throw new IllegalArgumentException("backup record walFile must not be blank");
        }
        if (walFileIndex < 0L) {
            throw new IllegalArgumentException(
                    "backup record walFileIndex must be >= 0: " + walFileIndex);
        }
        if (walSequence <= 0L) {
            throw new IllegalArgumentException(
                    "backup record walSequence must be > 0: " + walSequence);
        }
    }

    /** 同（module, slot, walSequence）重复保存时记录一致性判断：备份路径与 WAL 位点完全一致。 */
    public boolean sameContent(BackupRecord other) {
        return other != null
                && walSequence == other.walSequence
                && walFileIndex == other.walFileIndex
                && walFile.equals(other.walFile)
                && backupPath.equals(other.backupPath);
    }
}
