package com.exchange.bootstrap.metrics;

import com.exchange.common.api.WalConsumedModel;
import com.exchange.common.api.WalConsumedQueryResult;
import com.exchange.wal.aeron.WalService;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpHandler;
import java.io.IOException;
import java.io.OutputStream;
import java.lang.System.Logger;
import java.lang.System.Logger.Level;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.function.BiFunction;

/**
 * WAL 重启申请/重启完成的本地 HTTP 控制处理器（沿用原 consumed 查询参数与响应）。
 *
 * <p>WAL 的 metrics HTTP 端口（默认仅绑定 127.0.0.1）登记三个 GET 路径：</p>
 * <ul>
 *   <li>{@code /wal/restart/apply}：重启申请；</li>
 *   <li>{@code /wal/restart/complete}：重启完成通知；</li>
 *   <li>{@code /wal/consumed}：兼容旧路径，现为重启申请别名。</li>
 * </ul>
 * <p>参数均为 {@code model=order|orderSlot|account|accountSlot} 与 {@code slot} 非负整数，
 * 响应字段保持原 consumed 查询格式。处理器不读取 WAL 文件；错误参数或越界 Slot 返回
 * 400，非 GET 方法返回 405。</p>
 */
public final class WalConsumedHttpHandler implements HttpHandler {

    private static final Logger LOG =
            System.getLogger(WalConsumedHttpHandler.class.getName());

    private final BiFunction<WalConsumedModel, Integer, WalConsumedQueryResult> query;

    /** WAL 进程内重启申请接口（关闭上游消费并返回稳定 consumed 快照）。 */
    public WalConsumedHttpHandler(WalService walService) {
        if (walService == null) {
            throw new IllegalArgumentException("walService must not be null");
        }
        this.query = walService::requestRestart;
    }

    /** 重启完成接口：按 model+slot 通知 WAL 重新开放上游消费。 */
    public static WalConsumedHttpHandler restartComplete(WalService walService) {
        if (walService == null) {
            throw new IllegalArgumentException("walService must not be null");
        }
        return new WalConsumedHttpHandler(walService::completeRestart);
    }

    /** 控制动作用于测试 HTTP 参数校验与响应格式：申请或完成，由注入函数决定。 */
    public WalConsumedHttpHandler(
            BiFunction<WalConsumedModel, Integer, WalConsumedQueryResult> query) {
        if (query == null) {
            throw new IllegalArgumentException("query must not be null");
        }
        this.query = query;
    }

    @Override
    public void handle(HttpExchange exchange) throws IOException {
        try {
            if (!"GET".equalsIgnoreCase(exchange.getRequestMethod())) {
                exchange.getResponseHeaders().set("Allow", "GET");
                sendJson(exchange, 405, error("method not allowed; use GET"));
                return;
            }
            Map<String, String> params = parseQuery(exchange.getRequestURI().getRawQuery());
            String rawModel = params.get("model");
            String rawSlot = params.get("slot");
            if (rawModel == null || rawModel.isBlank()) {
                throw new IllegalArgumentException("missing required query parameter: model");
            }
            if (rawSlot == null || rawSlot.isBlank()) {
                throw new IllegalArgumentException("missing required query parameter: slot");
            }
            WalConsumedModel model = WalConsumedModel.parse(rawModel);
            int slot;
            try {
                slot = Integer.parseInt(rawSlot.trim());
            } catch (NumberFormatException e) {
                throw new IllegalArgumentException("slot must be an integer: " + rawSlot, e);
            }
            WalConsumedQueryResult result = query.apply(model, slot);
            sendJson(exchange, 200, result.toJson());
        } catch (IllegalArgumentException e) {
            sendJson(exchange, 400, error(e.getMessage()));
        } catch (RuntimeException e) {
            LOG.log(Level.WARNING, "failed to handle WAL restart control HTTP request", e);
            sendJson(exchange, 500, error("WAL restart control request failed"));
        } finally {
            exchange.close();
        }
    }

    private static Map<String, String> parseQuery(String rawQuery) {
        Map<String, String> params = new LinkedHashMap<>();
        if (rawQuery == null || rawQuery.isEmpty()) {
            return params;
        }
        for (String part : rawQuery.split("&")) {
            if (part.isEmpty()) {
                continue;
            }
            int separator = part.indexOf('=');
            String rawName = separator < 0 ? part : part.substring(0, separator);
            String rawValue = separator < 0 ? "" : part.substring(separator + 1);
            String name = URLDecoder.decode(rawName, StandardCharsets.UTF_8);
            String value = URLDecoder.decode(rawValue, StandardCharsets.UTF_8);
            params.put(name, value);
        }
        return params;
    }

    private static void sendJson(HttpExchange exchange, int status, String body)
            throws IOException {
        byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
        exchange.getResponseHeaders().set(
                "Content-Type", "application/json; charset=utf-8");
        exchange.sendResponseHeaders(status, bytes.length);
        try (OutputStream out = exchange.getResponseBody()) {
            out.write(bytes);
        }
    }

    private static String error(String message) {
        String safe = message == null || message.isBlank()
                ? "invalid WAL restart control request"
                : message;
        return "{\"error\":\"" + escape(safe) + "\"}";
    }

    private static String escape(String value) {
        StringBuilder escaped = new StringBuilder(value.length());
        for (int i = 0; i < value.length(); i++) {
            char c = value.charAt(i);
            switch (c) {
                case '"' -> escaped.append("\\\"");
                case '\\' -> escaped.append("\\\\");
                case '\b' -> escaped.append("\\b");
                case '\f' -> escaped.append("\\f");
                case '\n' -> escaped.append("\\n");
                case '\r' -> escaped.append("\\r");
                case '\t' -> escaped.append("\\t");
                default -> {
                    if (c < 0x20) {
                        escaped.append(String.format("\\u%04x", (int) c));
                    } else {
                        escaped.append(c);
                    }
                }
            }
        }
        return escaped.toString();
    }
}
