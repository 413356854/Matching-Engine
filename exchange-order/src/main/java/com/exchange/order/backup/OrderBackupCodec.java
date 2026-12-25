package com.exchange.order.backup;

import com.exchange.common.backup.BackupModule;
import com.exchange.common.backup.BackupRecord;
import com.exchange.order.entrust.impl.OrderServiceImpl;
import com.exchange.order.matching.engine.MatchingEngine;
import com.exchange.wal.WalCorruptionException;
import com.exchange.wal.backup.BackupStateCodec;
import java.util.List;
import tools.jackson.databind.DeserializationFeature;
import tools.jackson.databind.json.JsonMapper;

/**
 * Order 备份模式内存记录的明文 JSON 编解码。
 *
 * <p>备份文件内容为明文 JSON（不做 encode）：元数据（module/slot/walFile/walFileIndex/
 * walSequence）+ {@code orders} 委托记录集 + {@code books} 各交易对订单簿记录集。</p>
 */
public final class OrderBackupCodec implements BackupStateCodec {

    private static final JsonMapper MAPPER = JsonMapper.builder()
            .disable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES)
            .build();

    private final OrderServiceImpl service;

    public OrderBackupCodec(OrderServiceImpl service) {
        if (service == null) {
            throw new IllegalArgumentException("order service must not be null");
        }
        this.service = service;
    }

    @Override
    public String encode(BackupRecord record) {
        OrderBackupState state = service.exportBackupState();
        Document document = new Document(
                record.module(),
                record.slot(),
                record.walFile(),
                record.walFileIndex(),
                record.walSequence(),
                System.currentTimeMillis(),
                state.orders(),
                state.books());
        return MAPPER.writerWithDefaultPrettyPrinter().writeValueAsString(document);
    }

    @Override
    public long decodeAndRestore(String json, BackupRecord record) {
        Document document;
        try {
            document = MAPPER.readValue(json, Document.class);
        } catch (RuntimeException e) {
            throw new WalCorruptionException(
                    "order 备份文件 JSON 解析失败: path=" + record.backupPath(), e);
        }
        if (document == null) {
            throw new WalCorruptionException(
                    "order 备份文件内容为空: path=" + record.backupPath());
        }
        if (document.module() != record.module()
                || document.slot() != record.slot()
                || document.walSequence() != record.walSequence()
                || document.walFileIndex() != record.walFileIndex()
                || !record.walFile().equals(document.walFile())) {
            throw new WalCorruptionException(
                    "order 备份文件元数据与备份记录不一致: path=" + record.backupPath()
                            + " expected=" + record.walFile() + "/" + record.walFileIndex()
                            + "/" + record.walSequence());
        }
        if (document.orders() == null || document.books() == null) {
            throw new WalCorruptionException(
                    "order 备份文件缺少 orders/books 记录集: path=" + record.backupPath());
        }
        service.restoreBackupState(new OrderBackupState(document.orders(), document.books()));
        long count = document.orders().size();
        for (MatchingEngine.EngineState book : document.books()) {
            if (book == null) {
                throw new WalCorruptionException(
                        "order 备份文件包含空订单簿记录: path=" + record.backupPath());
            }
            count += book.orders().size();
        }
        return count;
    }

    /** Order 备份 JSON 文件结构（明文 JSON）。 */
    public record Document(
            BackupModule module,
            int slot,
            String walFile,
            long walFileIndex,
            long walSequence,
            long createdAtMillis,
            List<OrderBackupState.OrderEntry> orders,
            List<MatchingEngine.EngineState> books) {
    }
}
