package com.exchange.admin.rpc;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

/**
 * 通过账户服务 HTTP 接口读取用户余额的实现。
 *
 * <p>调用 {@code GET {account-url}/api/account/balances?userId=N}，返回体形如：
 * {@code {"success":true,"reason":null,"userId":101,"balances":[
 * {"userId":101,"currency":"BTC","available":0,"frozen":0,"seq":0}, ...]}}。
 * 使用正则解析固定字段，避免为单个只读接口引入额外 JSON 依赖。连接超时/读取超时
 * 受 {@code exchange.admin.user-account.timeout-ms} 控制。</p>
 */
@Component
public class HttpAccountBalancePort implements AccountBalancePort {

    private static final Pattern BALANCE_ENTRY = Pattern.compile(
            "\"currency\"\\s*:\\s*\"((?:\\\\.|[^\"\\\\])*)\"\\s*,"
                    + "\\s*\"available\"\\s*:\\s*(-?\\d+)\\s*,"
                    + "\\s*\"frozen\"\\s*:\\s*(-?\\d+)");
    private static final Pattern SUCCESS_FALSE = Pattern.compile("\"success\"\\s*:\\s*false");
    private static final Pattern REASON = Pattern.compile(
            "\"reason\"\\s*:\\s*\"((?:\\\\.|[^\"\\\\])*)\"");

    private final boolean enabled;
    private final String accountUrl;
    private final long timeoutMillis;
    private final HttpClient http;

    public HttpAccountBalancePort(
            @Value("${exchange.admin.user-account.enabled:true}") boolean enabled,
            @Value("${exchange.admin.user-account.account-url:http://127.0.0.1:9103}")
                    String accountUrl,
            @Value("${exchange.admin.user-account.timeout-ms:1500}") long timeoutMillis) {
        this.enabled = enabled;
        this.accountUrl = normalizeBase(accountUrl);
        this.timeoutMillis = Math.max(1L, timeoutMillis);
        this.http = HttpClient.newBuilder()
                .connectTimeout(Duration.ofMillis(this.timeoutMillis))
                // 账户服务 HTTP 在本机回环，显式直连，避免全局系统代理设置（机器人访问币安）影响
                .proxy(HttpClient.Builder.NO_PROXY)
                .build();
    }

    @Override
    public List<Balance> balances(long userId) {
        if (!enabled) {
            throw new AccountBalanceUnavailableException(
                    "账户余额查询已关闭（exchange.admin.user-account.enabled=false）");
        }
        if (userId <= 0L) {
            throw new IllegalArgumentException("userId must be > 0: " + userId);
        }
        String url = accountUrl + "/api/account/balances?userId=" + userId;
        try {
            HttpRequest request = HttpRequest.newBuilder(URI.create(url))
                    .timeout(Duration.ofMillis(timeoutMillis))
                    .header("Accept", "application/json")
                    .GET()
                    .build();
            HttpResponse<String> response = http.send(
                    request, HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
            String body = response.body() == null ? "" : response.body();
            if (response.statusCode() / 100 != 2) {
                throw new AccountBalanceUnavailableException(
                        "账户服务返回 HTTP " + response.statusCode() + errorDetail(body));
            }
            if (SUCCESS_FALSE.matcher(body).find()) {
                Matcher reason = REASON.matcher(body);
                String detail = reason.find() ? reason.group(1) : "unknown";
                throw new AccountBalanceUnavailableException(
                        "账户服务拒绝余额查询：" + detail);
            }
            List<Balance> balances = parseBalances(body);
            if (balances.isEmpty()) {
                throw new AccountBalanceUnavailableException("账户服务响应缺少 balances 数据");
            }
            return balances;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new AccountBalanceUnavailableException("余额查询被中断", e);
        } catch (AccountBalanceUnavailableException e) {
            throw e;
        } catch (Exception e) {
            String message = e.getMessage() == null ? e.getClass().getSimpleName() : e.getMessage();
            throw new AccountBalanceUnavailableException(
                    "账户服务不可达（" + accountUrl + "）：" + message, e);
        }
    }

    /** 解析 {@code balances} 数组；未识别到条目时返回空列表。 */
    static List<Balance> parseBalances(String body) {
        List<Balance> result = new ArrayList<>();
        if (body == null || body.isBlank()) {
            return result;
        }
        Matcher matcher = BALANCE_ENTRY.matcher(body);
        while (matcher.find()) {
            try {
                result.add(new Balance(
                        unescape(matcher.group(1)),
                        Long.parseLong(matcher.group(2)),
                        Long.parseLong(matcher.group(3))));
            } catch (NumberFormatException ignored) {
                // 跳过格式异常的条目
            }
        }
        return result;
    }

    private static String errorDetail(String body) {
        if (body == null || body.isBlank()) {
            return "";
        }
        String compact = body.replaceAll("\\s+", " ").trim();
        return "：" + (compact.length() > 160 ? compact.substring(0, 160) + "…" : compact);
    }

    private static String normalizeBase(String raw) {
        String base = raw == null ? "" : raw.trim();
        while (base.endsWith("/")) {
            base = base.substring(0, base.length() - 1);
        }
        return base;
    }

    private static String unescape(String value) {
        return value.replace("\\\"", "\"").replace("\\\\", "\\");
    }
}
