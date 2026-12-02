package com.me.seq.server;

import com.me.seq.protocol.ModuleId;
import java.nio.file.Path;
import java.util.Set;

/** 序列号服务配置。 */
public record SeqServerConfig(
        Path dir,
        String channel,
        int appendStreamId,
        int ackStreamId,
        int controlStreamId,
        boolean embeddedDriver,
        boolean dirDeleteOnStart,
        int termBufferLength,
        int maxMessageBytes,
        Set<ModuleId> modules,
        WalConfig walConfig) {

    public SeqServerConfig {
        if (dir == null) {
            throw new IllegalArgumentException("dir is required");
        }
        if (channel == null || channel.isBlank()) {
            throw new IllegalArgumentException("channel is required");
        }
        if (appendStreamId <= 0 || ackStreamId <= 0 || controlStreamId <= 0) {
            throw new IllegalArgumentException("stream ids must be positive");
        }
        if (appendStreamId == ackStreamId || appendStreamId == controlStreamId
                || ackStreamId == controlStreamId) {
            throw new IllegalArgumentException("stream ids must differ");
        }
        if (maxMessageBytes < 1024 || maxMessageBytes > termBufferLength) {
            throw new IllegalArgumentException("maxMessageBytes out of range: " + maxMessageBytes);
        }
        modules = Set.copyOf(modules);
        if (modules.isEmpty()) {
            throw new IllegalArgumentException("modules must not be empty");
        }
    }

    public static SeqServerConfig defaults(Path dir) {
        return new SeqServerConfig(dir, "aeron:ipc", 1001, 1002, 1003,
                true, false, 16 * 1024 * 1024, 2 * 1024 * 1024,
                Set.of(ModuleId.ORDER, ModuleId.ACCOUNT), WalConfig.defaults());
    }

    public Path aeronDir() {
        return dir.resolve("aeron");
    }

    public Path walDir() {
        return dir.resolve("wal");
    }

    public Path epochFile() {
        return dir.resolve("epochs");
    }
}
