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
 * walSequence）+ 持久化资金流水序号 {@code eventSequence}（低 48 位，与
 * {@code MatchingEngine.tradeSequence} 同理）+ {@code accounts} 每个用户的余额记录集。
 * 旧备份 JSON 缺少 {@code eventSequence} 时保留当前引擎内存中的序号（新进程为 0）。</p>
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
                engine.eventSequence(),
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
        // 旧备份 JSON 无 eventSequence 字段：保留当前内存序号（回放器新进程为 0 起步）。
        long eventSequence = document.eventSequence() == null
                ? engine.eventSequence()
                : document.eventSequence();
        engine.restoreStates(document.accounts(), eventSequence);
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
            Long eventSequence,
            List<AccountEngine.AccountState> accounts) {
    }
}
