package com.exchange.websocket.config;

/**
 * WebSocket 盘口推送配置（{@code config/websocket.properties}，前缀 {@code websocket.*}）。
 *
 * @param port             WebSocket 监听端口，默认 9108（测试可传 0 使用随机端口）
 * @param path             盘口订阅端点路径，默认 {@code /ws/orderbook}
 * @param pushIntervalMs   服务端定时推送盘口快照的间隔，默认 200ms
 * @param defaultDepth     客户端未指定 {@code depth} 时每边返回的档位数，默认 20
 * @param maxDepth         单边档位数上限，客户端请求更大时截断，默认 100
 * @param allowedOrigins   握手 Origin 白名单，逗号分隔；{@code *} 表示不限制
 */
public record WebSocketProperties(
        int port,
        String path,
        int pushIntervalMs,
        int defaultDepth,
        int maxDepth,
        String allowedOrigins) {

    public static final int DEFAULT_PORT = 9_108;
    public static final String DEFAULT_PATH = "/ws/orderbook";
    public static final int DEFAULT_PUSH_INTERVAL_MS = 200;
    public static final int DEFAULT_DEPTH = 20;
    public static final int DEFAULT_MAX_DEPTH = 100;
    public static final String DEFAULT_ALLOWED_ORIGINS = "*";

    private static final int MIN_PUSH_INTERVAL_MS = 10;

    public WebSocketProperties {
        if (port < 0 || port > 65_535) {
            throw new IllegalArgumentException("websocket.port must be in [0, 65535]: " + port);
        }
        if (path == null || path.isBlank() || !path.startsWith("/")) {
            throw new IllegalArgumentException(
                    "websocket.path must start with '/': " + path);
        }
        path = path.strip();
        if (pushIntervalMs < MIN_PUSH_INTERVAL_MS) {
            throw new IllegalArgumentException(
                    "websocket.push-interval-ms must be >= " + MIN_PUSH_INTERVAL_MS
                            + ": " + pushIntervalMs);
        }
        if (maxDepth < 1) {
            throw new IllegalArgumentException("websocket.max-depth must be >= 1: " + maxDepth);
        }
        if (defaultDepth < 1 || defaultDepth > maxDepth) {
            throw new IllegalArgumentException(
                    "websocket.default-depth must be in [1, " + maxDepth + "]: " + defaultDepth);
        }
        if (allowedOrigins == null || allowedOrigins.isBlank()) {
            allowedOrigins = DEFAULT_ALLOWED_ORIGINS;
        }
        allowedOrigins = allowedOrigins.strip();
    }

    /** 默认配置：9108 端口、/ws/orderbook、每 200ms 推送一次、双边各 20 档。 */
    public static WebSocketProperties defaults() {
        return new WebSocketProperties(
                DEFAULT_PORT, DEFAULT_PATH, DEFAULT_PUSH_INTERVAL_MS,
                DEFAULT_DEPTH, DEFAULT_MAX_DEPTH, DEFAULT_ALLOWED_ORIGINS);
    }
}
