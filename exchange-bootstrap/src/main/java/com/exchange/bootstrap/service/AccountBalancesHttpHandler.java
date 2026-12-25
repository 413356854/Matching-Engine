package com.exchange.bootstrap.service;

import com.exchange.account.partition.AccountPartitions;
import com.exchange.account.partition.AccountSlot;
import com.exchange.bootstrap.config.MarketRegistry;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpHandler;
import java.io.IOException;
import java.io.OutputStream;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * 前端交易页余额查询接口（挂载在 Account 服务 HTTP 端口 9103）：
 * {@code GET /api/account/balances?userId=101}。
 *
 * <p>返回 {@code {"success":true,"reason":null,"userId":101,"balances":[
 * {"userId":101,"currency":"BTC","available":0,"frozen":0,"seq":0}, ...]}}，
 * 与源前端 {@code fetchBalances} 的结构保持一致。账户尚未在 Account 状态中出现时返回各币种 0，
 * 不会创建账户。读取为跨线程实时快照，可能观察到轻微的在途更新（与当前委托实时查询同语义）。</p>
 */
public final class AccountBalancesHttpHandler implements HttpHandler {

    private final AccountPartitions partitions;
    private final MarketRegistry market;

    public AccountBalancesHttpHandler(AccountPartitions partitions, MarketRegistry market) {
        if (partitions == null) {
            throw new IllegalArgumentException("partitions must not be null");
        }
        if (market == null) {
            throw new IllegalArgumentException("market must not be null");
        }
        this.partitions = partitions;
        this.market = market;
    }

    @Override
    public void handle(HttpExchange exchange) throws IOException {
        try {
            if (!"GET".equalsIgnoreCase(exchange.getRequestMethod())) {
                exchange.getResponseHeaders().set("Allow", "GET");
                writeJson(exchange, 405, errorJson("METHOD_NOT_ALLOWED", "only GET is supported"));
                return;
            }
            Map<String, String> params = parseQueryString(exchange.getRequestURI().getRawQuery());
            String rawUserId = params.get("userId");
            long userId;
            try {
                userId = rawUserId == null ? 0L : Long.parseLong(rawUserId.trim());
            } catch (NumberFormatException e) {
                userId = 0L;
            }
            if (userId <= 0L) {
                writeJson(exchange, 400, errorJson("USER_ID_INVALID", "userId must be a positive integer"));
                return;
            }
            writeJson(exchange, 200, balancesJson(userId));
        } finally {
            exchange.close();
        }
    }

    private String balancesJson(long userId) {
        AccountSlot slot = partitions.findAccount(userId);
        StringBuilder out = new StringBuilder(256);
        out.append("{\"success\":true,\"reason\":null,\"userId\":").append(userId)
                .append(",\"balances\":[");
        int count = market.accountCount();
        for (int accountId = 0; accountId < count; accountId++) {
            if (accountId > 0) {
                out.append(',');
            }
            long available = slot == null ? 0L : slot.available(accountId);
            long frozen = slot == null ? 0L : slot.frozen(accountId);
            out.append("{\"userId\":").append(userId)
                    .append(",\"currency\":\"").append(escape(market.accountName(accountId)))
                    .append("\",\"available\":").append(available)
                    .append(",\"frozen\":").append(frozen)
                    .append(",\"seq\":0}");
        }
        out.append("]}");
        return out.toString();
    }

    private static String errorJson(String reason, String message) {
        return "{\"success\":false,\"reason\":\"" + escape(reason)
                + "\",\"message\":\"" + escape(message) + "\"}";
    }

    private static Map<String, String> parseQueryString(String rawQuery) {
        Map<String, String> params = new LinkedHashMap<>();
        if (rawQuery == null || rawQuery.isEmpty()) {
            return params;
        }
        for (String pair : rawQuery.split("&")) {
            if (pair.isEmpty()) {
                continue;
            }
            int equals = pair.indexOf('=');
            String key = equals >= 0 ? pair.substring(0, equals) : pair;
            String value = equals >= 0 ? pair.substring(equals + 1) : "";
            try {
                key = URLDecoder.decode(key, StandardCharsets.UTF_8);
                value = URLDecoder.decode(value, StandardCharsets.UTF_8);
            } catch (IllegalArgumentException e) {
                continue;
            }
            if (!key.isEmpty()) {
                params.put(key, value);
            }
        }
        return params;
    }

    private static String escape(String value) {
        if (value == null) {
            return "";
        }
        return value.replace("\\", "\\\\").replace("\"", "\\\"");
    }

    private static void writeJson(HttpExchange exchange, int status, String body)
            throws IOException {
        byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
        exchange.getResponseHeaders().set("Content-Type", "application/json; charset=utf-8");
        exchange.sendResponseHeaders(status, bytes.length);
        try (OutputStream out = exchange.getResponseBody()) {
            out.write(bytes);
        }
    }
}
