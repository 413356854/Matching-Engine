package com.me.seq.aeron;

/**
 * seq.aeron driver 的宿主侧配置。
 *
 * <p>driver 归 seq 模块所有：单 jar 演示由 {@code SeqAeronHost} 在应用进程内启动，
 * 独立部署由 {@code SeqServerMain} 在 seq 进程内启动。业务模块只作为 Aeron 客户端
 * 连接同一个目录，不再自行 launch driver。
 *
 * <p>只包含 driver 自身的参数（目录、term buffer 长度、目录清理策略）；
 * stream id / channel 等客户端参数仍由各业务模块的 {@code app.aeron.*} 配置提供。
 *
 * @param dir                 media driver 目录（业务进程与 seq 进程必须指向同一路径）
 * @param termBufferLength    driver 默认 term buffer 长度（IPC publication 可再按
 *                            channel 的 {@code term-length} 覆盖，如 seq 流的 64MiB）
 * @param dirDeleteOnStart    启动时是否清空目录；独立部署建议 false，避免误删未消费 term
 * @param dirDeleteOnShutdown 关闭时是否清空目录
 */
public record SeqAeronConfig(
        String dir,
        int termBufferLength,
        boolean dirDeleteOnStart,
        boolean dirDeleteOnShutdown) {

    private static final int MIN_TERM_BUFFER_LENGTH = 64 * 1024;

    public SeqAeronConfig {
        if (dir == null || dir.isBlank()) {
            throw new IllegalArgumentException("seq aeron dir must not be blank");
        }
        if (termBufferLength < MIN_TERM_BUFFER_LENGTH
                || Integer.bitCount(termBufferLength) != 1) {
            throw new IllegalArgumentException(
                    "seq aeron term buffer length must be a power of two >= "
                            + MIN_TERM_BUFFER_LENGTH + ": " + termBufferLength);
        }
    }
}
