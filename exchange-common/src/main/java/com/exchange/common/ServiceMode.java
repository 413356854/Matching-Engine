package com.exchange.common;

import java.util.Locale;

/**
 * 服务运行模式：
 * <ul>
 *   <li>{@link #PRODUCTION}：正常模式，消费/产出 Aeron 队列消息；</li>
 *   <li>{@link #BACKUP}：备份模式，不连接 Aeron、不消费也不产出任何 Aeron 消息，只从
 *       WAL 目录加载文件并顺序回放执行。</li>
 * </ul>
 */
public enum ServiceMode {

    PRODUCTION,
    BACKUP;

    /**
     * 解析模式配置值；空值默认为 {@link #PRODUCTION}。取值不区分大小写。
     */
    public static ServiceMode parse(String raw) {
        if (raw == null || raw.isBlank()) {
            return PRODUCTION;
        }
        String normalized = raw.trim().toLowerCase(Locale.ROOT);
        return switch (normalized) {
            case "production", "prod" -> PRODUCTION;
            case "backup", "bak", "replay" -> BACKUP;
            default -> throw new IllegalArgumentException(
                    "invalid service mode: " + raw + " (expected production|backup)");
        };
    }

    public boolean isBackup() {
        return this == BACKUP;
    }
}
