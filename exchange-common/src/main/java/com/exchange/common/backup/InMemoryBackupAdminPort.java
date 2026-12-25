package com.exchange.common.backup;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.NavigableMap;
import java.util.Optional;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;

/**
 * 内存实现的 {@link BackupAdminPort}，用于测试/本地联调；行为与 admin 备份表接口一致：
 * 按（module, slot）维护有序序列号备份记录（备份文件路径 + WAL 位点），保存时同序列号
 * 同内容幂等、内容不一致抛出“双重序列号异常”。
 */
public final class InMemoryBackupAdminPort implements BackupAdminPort {

    private final Map<String, NavigableMap<Long, BackupRecord>> records =
            new ConcurrentHashMap<>();

    @Override
    public synchronized Optional<BackupRecord> findLatest(BackupModule module, int slot) {
        NavigableMap<Long, BackupRecord> map = records.get(key(module, slot));
        if (map == null || map.isEmpty()) {
            return Optional.empty();
        }
        return Optional.of(map.lastEntry().getValue());
    }

    @Override
    public synchronized List<BackupRecord> listRecords(
            BackupModule module, int slot, long afterSequence, Long toSequence, int limit) {
        if (limit < 1) {
            throw new IllegalArgumentException("limit must be >= 1: " + limit);
        }
        NavigableMap<Long, BackupRecord> map = records.get(key(module, slot));
        if (map == null || map.isEmpty()) {
            return List.of();
        }
        long from = afterSequence + 1L;
        NavigableMap<Long, BackupRecord> tail = map.tailMap(from, true);
        List<BackupRecord> result = new ArrayList<>(Math.min(limit, tail.size()));
        for (BackupRecord record : tail.values()) {
            if (toSequence != null && record.walSequence() > toSequence) {
                break;
            }
            result.add(record);
            if (result.size() >= limit) {
                break;
            }
        }
        return result;
    }

    @Override
    public synchronized SaveResult saveRecords(List<BackupRecord> incoming) {
        if (incoming == null) {
            throw new IllegalArgumentException("records must not be null");
        }
        int saved = 0;
        int duplicates = 0;
        for (BackupRecord record : incoming) {
            if (record == null) {
                throw new IllegalArgumentException("backup record must not be null");
            }
            NavigableMap<Long, BackupRecord> map =
                    records.computeIfAbsent(key(record.module(), record.slot()),
                            ignored -> new TreeMap<>());
            BackupRecord existing = map.get(record.walSequence());
            if (existing == null) {
                map.put(record.walSequence(), record);
                saved++;
            } else if (existing.sameContent(record)) {
                duplicates++;
            } else {
                throw new IllegalStateException("双重序列号异常: module=" + record.module()
                        + " slot=" + record.slot() + " sequence=" + record.walSequence());
            }
        }
        return new SaveResult(saved, duplicates);
    }

    /** 测试辅助：清空所有记录。 */
    public synchronized void clear() {
        records.clear();
    }

    private static String key(BackupModule module, int slot) {
        return module.code() + ":" + slot;
    }
}
