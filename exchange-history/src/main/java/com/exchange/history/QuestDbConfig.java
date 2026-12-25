package com.exchange.history;

import java.util.HashMap;
import java.util.Map;
import java.util.Properties;

/**
 * 历史库（QuestDB）连接与写入参数。
 *
 * <p>这是本项目<b>专用</b>的 QuestDB 实例：独立数据目录（{@code data/questdb}）与独立端口
 * （HTTP 19000 / PG 18812 / ILP 19009），与机器上原有的 9000/8812/9009 实例及其表完全隔离。</p>
 */
public record QuestDbConfig(
        String host,
        int httpPort,
        int pgPort,
        int ilpPort,
        String user,
        String password,
        String database,
        boolean enabled,
        int queueCapacity,
        int batchSize,
        int flushIntervalMs,
        int connectTimeoutMs,
        int reconnectBackoffMs,
        Map<Integer, String> symbols,
        Map<Integer, String> accounts,
        boolean initSchema) {

    public static final String DEFAULT_HOST = "localhost";
    public static final int DEFAULT_HTTP_PORT = 19000;
    public static final int DEFAULT_PG_PORT = 18812;
    public static final int DEFAULT_ILP_PORT = 19009;

    public QuestDbConfig {
        if (host == null || host.isBlank()) {
            host = DEFAULT_HOST;
        }
        if (pgPort <= 0) {
            pgPort = DEFAULT_PG_PORT;
        }
        if (ilpPort <= 0) {
            ilpPort = DEFAULT_ILP_PORT;
        }
        if (httpPort <= 0) {
            httpPort = DEFAULT_HTTP_PORT;
        }
        if (user == null || user.isBlank()) {
            user = "admin";
        }
        if (password == null) {
            password = "quest";
        }
        if (database == null || database.isBlank()) {
            database = "qdb_matching_flash";
        }
        if (queueCapacity < 1024) {
            queueCapacity = 65_536;
        }
        if (batchSize < 1) {
            batchSize = 1_000;
        }
        if (flushIntervalMs < 1) {
            flushIntervalMs = 500;
        }
        if (connectTimeoutMs < 100) {
            connectTimeoutMs = 2_000;
        }
        if (reconnectBackoffMs < 50) {
            reconnectBackoffMs = 2_000;
        }
        symbols = Map.copyOf(symbols == null ? Map.of() : symbols);
        accounts = Map.copyOf(accounts == null ? Map.of() : accounts);
    }

    /** 只读启用开关，其余字段给默认值。 */
    public static QuestDbConfig disabled() {
        return new QuestDbConfig(DEFAULT_HOST, DEFAULT_HTTP_PORT, DEFAULT_PG_PORT, DEFAULT_ILP_PORT,
                "admin", "quest", "qdb_matching_flash", false, 65_536, 1_000, 500, 2_000, 2_000,
                Map.of(), Map.of(), false);
    }

    public static QuestDbConfig from(Properties properties) {
        Map<Integer, String> symbols = mapping(properties.getProperty(
                "history.symbols", "1:BTCUSDT,2:ETHUSDT"));
        Map<Integer, String> accounts = mapping(properties.getProperty(
                "history.accounts", "0:BTC,1:USDT,2:ETH"));
        return new QuestDbConfig(
                properties.getProperty("history.questdb.host", DEFAULT_HOST),
                intProperty(properties, "history.questdb.http-port", DEFAULT_HTTP_PORT),
                intProperty(properties, "history.questdb.pg-port", DEFAULT_PG_PORT),
                intProperty(properties, "history.questdb.ilp-port", DEFAULT_ILP_PORT),
                properties.getProperty("history.questdb.user", "admin"),
                properties.getProperty("history.questdb.password", "quest"),
                properties.getProperty("history.questdb.database", "qdb_matching_flash"),
                Boolean.parseBoolean(properties.getProperty("history.enabled", "false")),
                intProperty(properties, "history.queue-capacity", 65_536),
                intProperty(properties, "history.batch-size", 1_000),
                intProperty(properties, "history.flush-interval-ms", 500),
                intProperty(properties, "history.connect-timeout-ms", 2_000),
                intProperty(properties, "history.reconnect-backoff-ms", 2_000),
                symbols,
                accounts,
                Boolean.parseBoolean(properties.getProperty("history.init-schema", "true")));
    }

    /** 解析 {@code id:name,id:name} 形式的映射，非法条目忽略并回落到默认命名。 */
    private static Map<Integer, String> mapping(String raw) {
        Map<Integer, String> result = new HashMap<>();
        if (raw == null || raw.isBlank()) {
            return result;
        }
        for (String entry : raw.split(",")) {
            int colon = entry.indexOf(':');
            if (colon <= 0) {
                continue;
            }
            try {
                result.put(
                        Integer.parseInt(entry.substring(0, colon).trim()),
                        entry.substring(colon + 1).trim());
            } catch (NumberFormatException ignored) {
                // 忽略非法条目
            }
        }
        return result;
    }

    private static int intProperty(Properties properties, String key, int defaultValue) {
        String raw = properties.getProperty(key);
        if (raw == null || raw.isBlank()) {
            return defaultValue;
        }
        try {
            return Integer.parseInt(raw.trim());
        } catch (NumberFormatException e) {
            return defaultValue;
        }
    }

    /** symbolId → QuestDB SYMBOL 值；未配置时与 admin 审计表保持一致的 {@code SYMBOL-<id>}。 */
    public String symbolName(int symbolId) {
        String name = symbols.get(symbolId);
        return name != null ? name : "SYMBOL-" + symbolId;
    }

    /** accountId → QuestDB SYMBOL 值（默认 {@code ACCOUNT-<id>}）。 */
    public String accountName(int accountId) {
        String name = accounts.get(accountId);
        return name != null ? name : "ACCOUNT-" + accountId;
    }

    /** 该实例的 JDBC 连接串（供外部 BI / DBeaver 直连查询）。 */
    public String jdbcUrl() {
        return "jdbc:postgresql://" + host + ":" + pgPort + "/" + database;
    }
}
