package com.exchange.account.backup;

import com.exchange.account.partition.AccountEngine;
import com.exchange.common.backup.BackupModule;
import com.exchange.common.backup.BackupRecord;
import com.exchange.wal.WalCorruptionException;
import com.exchange.wal.backup.BackupStateCodec;
import java.util.List;
import tools.jackson.databind.DeserializationFeature;
import tools.jackson.databind.json.JsonMapper;

/**
 * Account 备份模式内存记录的明文 JSON 编解码。
 *
 * <p>备份文件内容为明文 JSON（不做 encode）：元数据（module/slot/walFile/walFileIndex/
 * walSequence）+ {@code accounts} 每个用户的余额记录集。</p>
 */
public final class AccountBackupCodec implements BackupStateCodec {

    private static final JsonMapper MAPPER = JsonMapper.builder()
            .disable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES)
            .build();

    private final AccountEngine engine;

    public AccountBackupCodec(AccountEngine engine) {
        if (engine == null) {
            throw new IllegalArgumentException("account engine must not be null");
        }
        this.engine = engine;
    }

    @Override
    public String encode(BackupRecord record) {
        List<AccountEngine.AccountState> accounts = engine.exportStates();
        Document document = new Document(
                record.module(),
                record.slot(),
                record.walFile(),
                record.walFileIndex(),
                record.walSequence(),
                System.currentTimeMillis(),
                accounts);
        return MAPPER.writerWithDefaultPrettyPrinter().writeValueAsString(document);
    }

    @Override
    public long decodeAndRestore(String json, BackupRecord record) {
        Document document;
        try {
            document = MAPPER.readValue(json, Document.class);
        } catch (RuntimeException e) {
            throw new WalCorruptionException(
                    "account 备份文件 JSON 解析失败: path=" + record.backupPath(), e);
        }
        if (document == null) {
            throw new WalCorruptionException(
                    "account 备份文件内容为空: path=" + record.backupPath());
        }
        if (document.module() != record.module()
                || document.slot() != record.slot()
                || document.walSequence() != record.walSequence()
                || document.walFileIndex() != record.walFileIndex()
                || !record.walFile().equals(document.walFile())) {
            throw new WalCorruptionException(
                    "account 备份文件元数据与备份记录不一致: path=" + record.backupPath()
                            + " expected=" + record.walFile() + "/" + record.walFileIndex()
                            + "/" + record.walSequence());
        }
        if (document.accounts() == null) {
            throw new WalCorruptionException(
                    "account 备份文件缺少 accounts 记录集: path=" + record.backupPath());
        }
        engine.restoreStates(document.accounts());
        long count = 0L;
        for (AccountEngine.AccountState account : document.accounts()) {
            count += account.balances().size();
        }
        return count;
    }

    /** Account 备份 JSON 文件结构（明文 JSON）。 */
    public record Document(
            BackupModule module,
            int slot,
            String walFile,
            long walFileIndex,
            long walSequence,
            long createdAtMillis,
            List<AccountEngine.AccountState> accounts) {
    }
}
