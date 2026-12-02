package com.me.seq.server;

import com.me.seq.protocol.ModuleId;
import com.me.seq.protocol.Status;
import com.me.seq.protocol.WalRecord;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Collection;
import java.util.List;
import java.util.Locale;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** 按模块路由的 WAL 集合。 */
public final class WalStore implements AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(WalStore.class);

    private final Path root;
    private final WalConfig config;
    private final ConcurrentHashMap<ModuleId, ModuleWal> wals = new ConcurrentHashMap<>();

    public WalStore(Path root, WalConfig config) throws IOException {
        this.root = root;
        this.config = config;
        Files.createDirectories(root);
    }

    public void openAll(Collection<ModuleId> modules) throws IOException {
        for (ModuleId module : modules) {
            wal(module);
        }
    }

    private ModuleWal wal(ModuleId module) throws IOException {
        ModuleWal existing = wals.get(module);
        if (existing != null) {
            return existing;
        }
        synchronized (wals) {
            existing = wals.get(module);
            if (existing == null) {
                existing = new ModuleWal(module,
                        root.resolve(module.name().toLowerCase(Locale.ROOT)), config);
                wals.put(module, existing);
            }
            return existing;
        }
    }

    public CompletableFuture<AppendResult> append(WalRecord record) {
        try {
            return wal(ModuleId.fromId(record.module())).append(record);
        } catch (IOException | RuntimeException e) {
            log.error("failed to open WAL for module {}", record.module(), e);
            CompletableFuture<AppendResult> future = new CompletableFuture<>();
            future.complete(new AppendResult(record.opSeq(), 0, Status.IO_ERROR, 0));
            return future;
        }
    }

    public long lastOpSeq(ModuleId module) {
        ModuleWal wal = wals.get(module);
        return wal == null ? 0 : wal.lastOpSeq();
    }

    public long durableOpSeq(ModuleId module) {
        ModuleWal wal = wals.get(module);
        return wal == null ? 0 : wal.durableOpSeq();
    }

    public List<byte[]> readRaw(ModuleId module, long fromOpSeq, int maxBytes, int maxRecords) {
        ModuleWal wal = wals.get(module);
        return wal == null ? List.of() : wal.readRaw(fromOpSeq, maxBytes, maxRecords);
    }

    public WalRecord lookup(ModuleId module, int linkType, long linkSeq) {
        ModuleWal wal = wals.get(module);
        return wal == null ? null : wal.lookup(linkType, linkSeq);
    }

    public long maxLinkSeq(ModuleId module, int linkType) {
        ModuleWal wal = wals.get(module);
        return wal == null ? 0 : wal.maxLinkSeq(linkType);
    }

    public WalRecord readRecord(ModuleId module, long opSeq) {
        ModuleWal wal = wals.get(module);
        return wal == null ? null : wal.readRecord(opSeq);
    }

    public int truncate(ModuleId module, long floorOpSeq) {
        ModuleWal wal = wals.get(module);
        return wal == null ? 0 : wal.truncate(floorOpSeq);
    }

    public boolean faulted(ModuleId module) {
        ModuleWal wal = wals.get(module);
        return wal != null && wal.faulted();
    }

    @Override
    public void close() {
        for (ModuleWal wal : wals.values()) {
            wal.close();
        }
        wals.clear();
    }
}
