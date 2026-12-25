package com.exchange.bootstrap.service;

import com.exchange.common.backup.BackupAdminPort;
import com.exchange.common.backup.BackupModule;
import com.exchange.common.backup.BackupRecord;
import com.exchange.wal.WalCorruptionException;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import tools.jackson.databind.DeserializationFeature;
import tools.jackson.databind.json.JsonMapper;

/**
 * Order/Account 备份模式访问 admin 内部备份接口的 HTTP 客户端。
 *
 * <p>调用 admin 的 {@code /internal/backup/**}（备份记录内容为内存记录备份 JSON 文件路径 +
 * WAL 位点）：</p>
 * <ul>
 *   <li>{@code GET /internal/backup/latest?module=&slot=}：最新一条备份记录（204 表示无记录）；</li>
 *   <li>{@code GET /internal/backup/records?module=&slot=&afterSequence=&toSequence=&limit=}：
 *       按序列号升序分页加载备份记录；</li>
 *   <li>{@code POST /internal/backup/records}：批量幂等保存备份记录（提交备份文件路径）。</li>
 * </ul>
 *
 * <p>Order/Account 模块不直接操作数据库，所有备份表查询/保存均通过本客户端调度 admin。</p>
 */
public final class HttpBackupAdminClient implements BackupAdminPort {

    private static final JsonMapper MAPPER = JsonMapper.builder()
            .disable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES)
            .build();

    private final String baseUrl;
    private final long timeoutMillis;
    private final HttpClient http;

    public HttpBackupAdminClient(String baseUrl, long timeoutMillis) {
        String normalized = baseUrl == null ? "" : baseUrl.trim();
        while (normalized.endsWith("/")) {
            normalized = normalized.substring(0, normalized.length() - 1);
        }
        if (normalized.isEmpty()) {
            throw new IllegalArgumentException("backup admin baseUrl must not be blank");
        }
        this.baseUrl = normalized;
        this.timeoutMillis = Math.max(1L, timeoutMillis);
        this.http = HttpClient.newBuilder()
                .connectTimeout(Duration.ofMillis(this.timeoutMillis))
                // admin 在本机回环，显式直连，避免全局系统代理影响
                .proxy(HttpClient.Builder.NO_PROXY)
                .build();
    }

    @Override
    public Optional<BackupRecord> findLatest(BackupModule module, int slot) {
        String url = baseUrl + "/internal/backup/latest?module="
                + encode(module.code()) + "&slot=" + slot;
        try {
            HttpResponse<String> response = http.send(
                    HttpRequest.newBuilder(URI.create(url))
                            .timeout(Duration.ofMillis(timeoutMillis))
                            .header("Accept", "application/json")
                            .GET()
                            .build(),
                    HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
            int status = response.statusCode();
            if (status == 204 || status == 404) {
                return Optional.empty();
            }
            String body = response.body() == null ? "" : response.body();
            ensureSuccess("查询最新备份记录", status, body);
            return Optional.of(MAPPER.readValue(body, BackupRecord.class));
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("查询最新备份记录被中断", e);
        } catch (RuntimeException e) {
            throw e;
        } catch (Exception e) {
            throw new IllegalStateException(
                    "查询最新备份记录失败（" + baseUrl + "）：" + e.getMessage(), e);
        }
    }

    @Override
    public List<BackupRecord> listRecords(
            BackupModule module, int slot, long afterSequence, Long toSequence, int limit) {
        StringBuilder url = new StringBuilder(baseUrl)
                .append("/internal/backup/records?module=").append(encode(module.code()))
                .append("&slot=").append(slot)
                .append("&afterSequence=").append(afterSequence)
                .append("&limit=").append(limit);
        if (toSequence != null) {
            url.append("&toSequence=").append(toSequence);
        }
        try {
            HttpResponse<String> response = http.send(
                    HttpRequest.newBuilder(URI.create(url.toString()))
                            .timeout(Duration.ofMillis(timeoutMillis))
                            .header("Accept", "application/json")
                            .GET()
                            .build(),
                    HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
            String body = response.body() == null ? "" : response.body();
            ensureSuccess("加载备份记录", response.statusCode(), body);
            if (body.isBlank()) {
                return List.of();
            }
            BackupRecord[] records = MAPPER.readValue(body, BackupRecord[].class);
            return Arrays.asList(records);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("加载备份记录被中断", e);
        } catch (RuntimeException e) {
            throw e;
        } catch (Exception e) {
            throw new IllegalStateException(
                    "加载备份记录失败（" + baseUrl + "）：" + e.getMessage(), e);
        }
    }

    @Override
    public SaveResult saveRecords(List<BackupRecord> records) {
        if (records == null) {
            throw new IllegalArgumentException("records must not be null");
        }
        if (records.isEmpty()) {
            return new SaveResult(0, 0);
        }
        try {
            String requestBody = MAPPER.writeValueAsString(Map.of("records", records));
            HttpRequest request = HttpRequest.newBuilder(
                            URI.create(baseUrl + "/internal/backup/records"))
                    .timeout(Duration.ofMillis(timeoutMillis))
                    .header("Content-Type", "application/json")
                    .header("Accept", "application/json")
                    .POST(HttpRequest.BodyPublishers.ofString(requestBody, StandardCharsets.UTF_8))
                    .build();
            HttpResponse<String> response = http.send(
                    request, HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
            String body = response.body() == null ? "" : response.body();
            ensureSuccess("保存备份记录", response.statusCode(), body);
            SaveResponse parsed = MAPPER.readValue(body, SaveResponse.class);
            return new SaveResult(parsed.saved(), parsed.duplicates());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("保存备份记录被中断", e);
        } catch (RuntimeException e) {
            throw e;
        } catch (Exception e) {
            throw new IllegalStateException(
                    "保存备份记录失败（" + baseUrl + "）：" + e.getMessage(), e);
        }
    }

    private static void ensureSuccess(String action, int status, String body) {
        if (status / 100 == 2) {
            return;
        }
        String message = errorMessage(body);
        if (message != null && message.contains("双重序列号异常")) {
            throw new WalCorruptionException(message);
        }
        throw new IllegalStateException(
                "admin 备份接口" + action + "失败: HTTP " + status
                        + (message == null || message.isBlank() ? "" : " " + message));
    }

    private static String errorMessage(String body) {
        if (body == null || body.isBlank()) {
            return null;
        }
        try {
            ErrorBody error = MAPPER.readValue(body, ErrorBody.class);
            if (error.message() != null && !error.message().isBlank()) {
                return error.message();
            }
            return error.error();
        } catch (RuntimeException e) {
            String compact = body.replaceAll("\\s+", " ").trim();
            return compact.length() > 200 ? compact.substring(0, 200) + "…" : compact;
        }
    }

    private static String encode(String value) {
        return URLEncoder.encode(value, StandardCharsets.UTF_8);
    }

    private record SaveResponse(int saved, int duplicates) {
    }

    private record ErrorBody(int status, String error, String message) {
    }
}
