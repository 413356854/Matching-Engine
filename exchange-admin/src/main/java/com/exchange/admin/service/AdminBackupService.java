package com.exchange.admin.service;

import com.exchange.admin.store.AdminStores;
import com.exchange.common.backup.BackupAdminPort;
import com.exchange.common.backup.BackupModule;
import com.exchange.common.backup.BackupRecord;
import java.util.List;
import java.util.Optional;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

/**
 * Order/Account 备份表服务：校验并查询/幂等保存内存记录备份记录（备份 JSON 文件路径 +
 * WAL 回放位点）。
 *
 * <p>同（module, slot, walSequence）仅允许一条记录：重复保存时备份路径与 WAL 位点一致
 * 视为幂等（计入 duplicates），不一致抛出包含“双重序列号异常”的异常。</p>
 */
@Service
public class AdminBackupService {

    public static final int MAX_PAGE_SIZE = 2_000;

    private final AdminStores.BackupStore store;

    public AdminBackupService(AdminStores.BackupStore store) {
        this.store = store;
    }

    public Optional<BackupRecord> latest(String module, int slot) {
        BackupModule parsed = parseModule(module);
        checkSlot(slot);
        return store.findLatest(parsed, slot);
    }

    public List<BackupRecord> records(
            String module,
            int slot,
            long afterSequence,
            Long toSequence,
            int limit) {
        BackupModule parsed = parseModule(module);
        checkSlot(slot);
        if (afterSequence < 0L) {
            throw new IllegalArgumentException(
                    "afterSequence must be >= 0: " + afterSequence);
        }
        if (toSequence != null && toSequence < afterSequence) {
            throw new IllegalArgumentException(
                    "toSequence must be >= afterSequence: " + toSequence);
        }
        if (limit < 1 || limit > MAX_PAGE_SIZE) {
            throw new IllegalArgumentException(
                    "limit must be in [1, " + MAX_PAGE_SIZE + "]: " + limit);
        }
        return store.list(parsed, slot, afterSequence, toSequence, limit);
    }

    @Transactional
    public BackupAdminPort.SaveResult save(List<BackupRecord> records) {
        if (records == null) {
            throw new IllegalArgumentException("records must not be null");
        }
        int saved = 0;
        int duplicates = 0;
        for (BackupRecord record : records) {
            validate(record);
            Optional<BackupRecord> existing = store.findBySequence(
                    record.module(), record.slot(), record.walSequence());
            if (existing.isPresent()) {
                if (existing.get().sameContent(record)) {
                    duplicates++;
                    continue;
                }
                throw new IllegalArgumentException(
                        "双重序列号异常: module=" + record.module().code()
                                + " slot=" + record.slot()
                                + " sequence=" + record.walSequence());
            }
            store.insert(record);
            saved++;
        }
        return new BackupAdminPort.SaveResult(saved, duplicates);
    }

    private static void validate(BackupRecord record) {
        if (record == null) {
            throw new IllegalArgumentException("backup record must not be null");
        }
        if (record.backupPath().isBlank()) {
            throw new IllegalArgumentException("backup record backupPath must not be blank");
        }
    }

    private static BackupModule parseModule(String raw) {
        return BackupModule.of(raw);
    }

    private static void checkSlot(int slot) {
        if (slot < 0) {
            throw new IllegalArgumentException("slot must be >= 0: " + slot);
        }
    }
}
