package com.me.seq.server;

import com.me.seq.protocol.ModuleId;
import java.io.IOException;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.AtomicMoveNotSupportedException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.util.List;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

/**
 * 每模块单调 epoch。append / report 必须带当前 epoch，旧实例被拒绝。
 *
 * <p>epoch 落盘后才返回；服务重启不会把已授予的 epoch 重新发出去。
 */
public final class EpochManager implements AutoCloseable {

    private final Path file;
    private final ConcurrentHashMap<ModuleId, AtomicLong> epochs = new ConcurrentHashMap<>();

    public EpochManager(Path file) throws IOException {
        this.file = file;
        load();
    }

    public synchronized long grant(ModuleId module) throws IOException {
        AtomicLong counter = epochs.computeIfAbsent(module, ignored -> new AtomicLong());
        long next = counter.incrementAndGet();
        persist();
        return next;
    }

    public long current(ModuleId module) {
        AtomicLong counter = epochs.get(module);
        return counter == null ? 0 : counter.get();
    }

    public boolean validate(ModuleId module, long epoch) {
        return epoch > 0 && epoch == current(module);
    }

    private void load() throws IOException {
        if (!Files.exists(file)) {
            return;
        }
        List<String> lines = Files.readAllLines(file, StandardCharsets.UTF_8);
        for (String line : lines) {
            String trimmed = line.strip();
            if (trimmed.isEmpty() || trimmed.startsWith("#")) {
                continue;
            }
            int split = trimmed.indexOf('=');
            if (split <= 0) {
                continue;
            }
            ModuleId module = ModuleId.valueOf(trimmed.substring(0, split));
            long epoch = Long.parseLong(trimmed.substring(split + 1));
            epochs.put(module, new AtomicLong(epoch));
        }
    }

    private void persist() throws IOException {
        StringBuilder builder = new StringBuilder();
        for (ModuleId module : ModuleId.values()) {
            builder.append(module.name()).append('=').append(current(module)).append('\n');
        }
        Path tmp = file.resolveSibling(file.getFileName() + ".tmp");
        Files.writeString(tmp, builder.toString(), StandardCharsets.UTF_8,
                StandardOpenOption.CREATE, StandardOpenOption.TRUNCATE_EXISTING,
                StandardOpenOption.WRITE);
        try (FileChannel channel = FileChannel.open(tmp, StandardOpenOption.WRITE)) {
            channel.force(true);
        }
        try {
            Files.move(tmp, file, StandardCopyOption.ATOMIC_MOVE,
                    StandardCopyOption.REPLACE_EXISTING);
        } catch (AtomicMoveNotSupportedException e) {
            Files.move(tmp, file, StandardCopyOption.REPLACE_EXISTING);
        }
    }

    @Override
    public void close() {
    }
}
