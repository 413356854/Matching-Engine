package com.exchange.wal.aeron;

import io.aeron.driver.MediaDriver;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;

/**
 * WAL 模块内嵌的 Aeron MediaDriver：所有服务的 Aeron driver 都由 WAL 进程创建，
 * 随 WAL 服务启停（对应 {@code config/wal.properties} 中的 {@code aeron.*} 配置）。
 */
public final class WalMediaDriver {

    /**
     * 默认 IPC term buffer 长度：8MB（Aeron 默认 64MB）。
     *
     * <p>IPC publication 的 log buffer 约为 3×term + 元数据；8MB term 对应约 24MB/流，
     * 单条消息上限 = min(16MB, 8MB/8) = 1MB，覆盖当前 45~110KB 的批次信封。</p>
     */
    public static final int DEFAULT_IPC_TERM_BUFFER_LENGTH = 8 * 1024 * 1024;

    private WalMediaDriver() {
    }

    public static MediaDriver launch(
            Path aeronDir, boolean deleteOnStart, boolean deleteOnShutdown) {
        return launch(aeronDir, deleteOnStart, deleteOnShutdown,
                DEFAULT_IPC_TERM_BUFFER_LENGTH);
    }

    public static MediaDriver launch(
            Path aeronDir, boolean deleteOnStart, boolean deleteOnShutdown,
            int ipcTermBufferLength) {
        if (aeronDir == null) {
            throw new IllegalArgumentException("aeronDir must not be null");
        }
        if (ipcTermBufferLength <= 0) {
            throw new IllegalArgumentException(
                    "ipcTermBufferLength must be > 0: " + ipcTermBufferLength);
        }
        Path dir = aeronDir.toAbsolutePath();
        try {
            Files.createDirectories(dir);
        } catch (IOException e) {
            throw new UncheckedIOException("failed to create aeron directory: " + dir, e);
        }
        return MediaDriver.launch(new MediaDriver.Context()
                .aeronDirectoryName(dir.toString())
                .ipcTermBufferLength(ipcTermBufferLength)
                .dirDeleteOnStart(deleteOnStart)
                .dirDeleteOnShutdown(deleteOnShutdown)
                .warnIfDirectoryExists(false));
    }
}
