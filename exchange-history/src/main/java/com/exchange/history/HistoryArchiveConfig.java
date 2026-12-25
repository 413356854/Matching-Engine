package com.exchange.history;

import java.nio.file.Path;
import java.util.Locale;
import java.util.Properties;

/**
 * history 服务内嵌 Aeron Archive 的配置（读取 {@code config/history.properties}）。
 *
 * <p>Archive 作为独立 agent 运行在 history 进程内，通过共享的 Aeron 目录连接 WAL 进程里
 * 的 MediaDriver，录制 {@code order-slot-N-history-aeron} / {@code order-slot-N-trade-aeron}
 * 两条历史流以及 {@code account-funds-flow-aeron} 资金流水流；history 再从 recording
 * 回放到独立的 replay Stream，解码后写 QuestDB，因此 QuestDB 慢或不可用不会反压
 * Order/Account 侧的消息生产。</p>
 *
 * <p>配置键：</p>
 * <ul>
 *   <li>{@code history.archive.dir}：Archive 数据目录（持久化，禁止随启动删除），默认
 *       {@code ./data/aeron-archive}</li>
 *   <li>{@code history.archive.control-channel}：Archive 控制通道（UDP，Archive 与客户端共用），
 *       默认 {@code aeron:udp?endpoint=localhost:18010}</li>
 *   <li>{@code history.archive.segment-file-length}：recording 分段文件大小，默认 {@code 64m}</li>
 *   <li>{@code history.archive.file-sync-level}：0=不强制刷盘（默认），1=刷数据，2=刷数据+元数据</li>
 *   <li>{@code history.replay.channel}：回放输出通道，默认 {@code aeron:ipc}</li>
 *   <li>{@code history.replay.order-history-stream-base}：委托历史回放 Stream 起始 ID，默认 5000</li>
 *   <li>{@code history.replay.trade-stream-base}：成交历史回放 Stream 起始 ID，默认 5100</li>
 *   <li>{@code history.replay.funds-stream-base}：资金流水回放 Stream ID，默认 5200</li>
 * </ul>
 */
public record HistoryArchiveConfig(
        Path archiveDir,
        String controlChannel,
        int segmentFileLength,
        int fileSyncLevel,
        String replayChannel,
        int orderReplayStreamBase,
        int tradeReplayStreamBase,
        int fundsReplayStreamBase) {

    public static final String DEFAULT_ARCHIVE_DIR = "./data/aeron-archive";
    public static final String DEFAULT_CONTROL_CHANNEL = "aeron:udp?endpoint=localhost:18010";
    public static final int DEFAULT_SEGMENT_FILE_LENGTH = 64 * 1024 * 1024;
    public static final int DEFAULT_FILE_SYNC_LEVEL = 0;
    public static final String DEFAULT_REPLAY_CHANNEL = "aeron:ipc";
    public static final int DEFAULT_ORDER_REPLAY_STREAM_BASE = 5_000;
    public static final int DEFAULT_TRADE_REPLAY_STREAM_BASE = 5_100;
    public static final int DEFAULT_FUNDS_REPLAY_STREAM_BASE = 5_200;

    public HistoryArchiveConfig {
        if (archiveDir == null) {
            archiveDir = Path.of(DEFAULT_ARCHIVE_DIR);
        }
        if (controlChannel == null || controlChannel.isBlank()) {
            controlChannel = DEFAULT_CONTROL_CHANNEL;
        }
        if (!controlChannel.startsWith("aeron:udp")) {
            throw new IllegalArgumentException(
                    "history.archive.control-channel must be aeron:udp: " + controlChannel);
        }
        if (segmentFileLength <= 0) {
            segmentFileLength = DEFAULT_SEGMENT_FILE_LENGTH;
        }
        if (fileSyncLevel < 0) {
            fileSyncLevel = DEFAULT_FILE_SYNC_LEVEL;
        }
        if (replayChannel == null || replayChannel.isBlank()) {
            replayChannel = DEFAULT_REPLAY_CHANNEL;
        }
        if (orderReplayStreamBase <= 0) {
            orderReplayStreamBase = DEFAULT_ORDER_REPLAY_STREAM_BASE;
        }
        if (tradeReplayStreamBase <= 0) {
            tradeReplayStreamBase = DEFAULT_TRADE_REPLAY_STREAM_BASE;
        }
        if (fundsReplayStreamBase <= 0) {
            fundsReplayStreamBase = DEFAULT_FUNDS_REPLAY_STREAM_BASE;
        }
    }

    /** 兼容增加资金流水回放流之前的 7 参数构造。 */
    public HistoryArchiveConfig(
            Path archiveDir,
            String controlChannel,
            int segmentFileLength,
            int fileSyncLevel,
            String replayChannel,
            int orderReplayStreamBase,
            int tradeReplayStreamBase) {
        this(archiveDir, controlChannel, segmentFileLength, fileSyncLevel, replayChannel,
                orderReplayStreamBase, tradeReplayStreamBase, DEFAULT_FUNDS_REPLAY_STREAM_BASE);
    }

    public static HistoryArchiveConfig defaults() {
        return new HistoryArchiveConfig(
                Path.of(DEFAULT_ARCHIVE_DIR), DEFAULT_CONTROL_CHANNEL,
                DEFAULT_SEGMENT_FILE_LENGTH, DEFAULT_FILE_SYNC_LEVEL, DEFAULT_REPLAY_CHANNEL,
                DEFAULT_ORDER_REPLAY_STREAM_BASE, DEFAULT_TRADE_REPLAY_STREAM_BASE,
                DEFAULT_FUNDS_REPLAY_STREAM_BASE);
    }

    public static HistoryArchiveConfig from(Properties properties) {
        if (properties == null) {
            return defaults();
        }
        return new HistoryArchiveConfig(
                Path.of(properties.getProperty("history.archive.dir", DEFAULT_ARCHIVE_DIR).trim()),
                properties.getProperty(
                        "history.archive.control-channel", DEFAULT_CONTROL_CHANNEL).trim(),
                intProperty(properties, "history.archive.segment-file-length",
                        DEFAULT_SEGMENT_FILE_LENGTH),
                intProperty(properties, "history.archive.file-sync-level",
                        DEFAULT_FILE_SYNC_LEVEL),
                properties.getProperty(
                        "history.replay.channel", DEFAULT_REPLAY_CHANNEL).trim(),
                intProperty(properties, "history.replay.order-history-stream-base",
                        DEFAULT_ORDER_REPLAY_STREAM_BASE),
                intProperty(properties, "history.replay.trade-stream-base",
                        DEFAULT_TRADE_REPLAY_STREAM_BASE),
                intProperty(properties, "history.replay.funds-stream-base",
                        DEFAULT_FUNDS_REPLAY_STREAM_BASE));
    }

    private static int intProperty(Properties properties, String key, int defaultValue) {
        String raw = properties.getProperty(key);
        if (raw == null || raw.isBlank()) {
            return defaultValue;
        }
        try {
            return parseSize(raw);
        } catch (IllegalArgumentException e) {
            return defaultValue;
        }
    }

    /** 解析带 k/m/g 后缀的大小（1k=1024）；无后缀按十进制整数解析。 */
    static int parseSize(String raw) {
        String value = raw.trim().toLowerCase(Locale.ROOT);
        long multiplier = 1L;
        char suffix = value.charAt(value.length() - 1);
        if (suffix == 'k' || suffix == 'm' || suffix == 'g') {
            multiplier = switch (suffix) {
                case 'k' -> 1_024L;
                case 'm' -> 1_024L * 1_024L;
                default -> 1_024L * 1_024L * 1_024L;
            };
            value = value.substring(0, value.length() - 1).trim();
        }
        long number = Long.parseLong(value);
        long bytes = number * multiplier;
        if (number < 0L || bytes > Integer.MAX_VALUE) {
            throw new IllegalArgumentException("size out of int range: " + raw);
        }
        return (int) bytes;
    }
}
