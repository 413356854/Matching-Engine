package com.exchange.history;

import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.stream.Collectors;

/**
 * 历史委托查询实现：按 {@link HistoryOrderQuery} 拼装 SQL，经 PG 线协议查询 QuestDB
 * {@code order_history} 表，返回分页结果。
 *
 * <p>SQL 只由已校验的数字参数、{@link OrderStatus} 枚举名和经过 {@link PgWireClient#literal}
 * 转义的字符串拼装，不接受任意 SQL 片段。每次查询新建一条 PG 连接（HTTP 处理线程并发安全），
 * 查询结束即关闭。</p>
 */
public final class HistoryOrderQueryService implements HistoryOrderQueryPort {

    private final QuestDbConfig config;

    public HistoryOrderQueryService(QuestDbConfig config) {
        if (config == null) {
            throw new IllegalArgumentException("config must not be null");
        }
        this.config = config;
    }

    @Override
    public HistoryOrderPage query(HistoryOrderQuery query) {
        if (query == null) {
            throw new IllegalArgumentException("query must not be null");
        }
        long offset;
        long upper;
        try {
            offset = Math.multiplyExact((long) query.page(), (long) query.size());
            upper = Math.addExact(offset, query.size());
        } catch (ArithmeticException e) {
            throw new IllegalArgumentException("page too large: " + query.page());
        }
        String storedSymbol = resolveStoredSymbol(config, query.symbol());
        String where = buildWhere(query, storedSymbol);
        try (PgWireClient client = PgWireClient.connect(config)) {
            long total = parseCount(client.query(buildCountSql(where)));
            if (total == 0L || offset >= total) {
                return new HistoryOrderPage(List.of(), query.page(), query.size(), total);
            }
            List<HistoryOrderItem> items = parseItems(
                    client.query(buildPageSql(where, offset, upper)));
            return new HistoryOrderPage(items, query.page(), query.size(), total);
        }
    }

    /** 把用户输入的交易对名称映射到 {@code order_history.symbol} 中存储的名称。 */
    static String resolveStoredSymbol(QuestDbConfig config, String raw) {
        if (raw == null || raw.isBlank()) {
            return null;
        }
        String trimmed = raw.trim();
        String key = compactSymbol(trimmed);
        for (String stored : config.symbols().values()) {
            if (stored != null && compactSymbol(stored).equals(key)) {
                return stored;
            }
        }
        return trimmed.toUpperCase(Locale.ROOT);
    }

    /** 归一化用于匹配的交易对键：忽略大小写与 {@code - / _} 分隔符（BTC-USDT → BTCUSDT）。 */
    private static String compactSymbol(String value) {
        StringBuilder out = new StringBuilder(value.length());
        for (int i = 0; i < value.length(); i++) {
            char c = value.charAt(i);
            if (c == '-' || c == '/' || c == '_' || Character.isWhitespace(c)) {
                continue;
            }
            out.append(Character.toUpperCase(c));
        }
        return out.toString();
    }

    static String buildWhere(HistoryOrderQuery query, String storedSymbol) {
        List<String> clauses = new ArrayList<>();
        if (query.scope() == HistoryOrderQuery.Scope.USER || query.userId() > 0L) {
            clauses.add("user_id = " + query.userId());
        }
        if (query.orderId() != null) {
            clauses.add("order_id = " + query.orderId());
        }
        if (storedSymbol != null) {
            clauses.add("symbol = " + PgWireClient.literal(storedSymbol));
        }
        if (!query.statuses().isEmpty()) {
            clauses.add("status in (" + query.statuses().stream()
                    .map(PgWireClient::literal)
                    .collect(Collectors.joining(", ")) + ")");
        }
        if (query.fromMicros() != null) {
            clauses.add("created_at >= cast(" + query.fromMicros() + " as timestamp)");
        }
        if (query.toMicros() != null) {
            clauses.add("created_at <= cast(" + query.toMicros() + " as timestamp)");
        }
        return clauses.isEmpty() ? "" : " where " + String.join(" and ", clauses);
    }

    static String buildCountSql(String where) {
        return "select count() from " + HistoryTables.ORDER_HISTORY + where;
    }

    static String buildPageSql(String where, long offset, long upper) {
        return "select order_id, user_id, symbol, side, status, price, quantity,"
                + " filled_quantity, remaining_quantity,"
                + " cast(created_at as long) as created_at_micros,"
                + " cast(updated_at as long) as updated_at_micros"
                + " from " + HistoryTables.ORDER_HISTORY + where
                + " order by updated_at desc, order_id desc"
                + " limit " + offset + ", " + upper;
    }

    static long parseCount(PgWireClient.ResultSet result) {
        if (result == null || result.rows().isEmpty() || result.rows().get(0).isEmpty()) {
            return 0L;
        }
        String value = result.rows().get(0).get(0);
        if (value == null || value.isBlank()) {
            return 0L;
        }
        try {
            return Long.parseLong(value.trim());
        } catch (NumberFormatException e) {
            throw new QuestDbException("invalid order_history count: " + value);
        }
    }

    static List<HistoryOrderItem> parseItems(PgWireClient.ResultSet result) {
        if (result == null || result.rows().isEmpty()) {
            return List.of();
        }
        List<HistoryOrderItem> items = new ArrayList<>(result.rows().size());
        for (List<String> row : result.rows()) {
            if (row.size() < 11) {
                continue;
            }
            try {
                items.add(new HistoryOrderItem(
                        longValue(row.get(0)),
                        longValue(row.get(1)),
                        text(row.get(2)),
                        text(row.get(3)),
                        text(row.get(4)),
                        longValue(row.get(5)),
                        longValue(row.get(6)),
                        longValue(row.get(7)),
                        longValue(row.get(8)),
                        longValue(row.get(9)),
                        longValue(row.get(10))));
            } catch (RuntimeException e) {
                throw new QuestDbException("invalid order_history row: " + row, e);
            }
        }
        return items;
    }

    private static long longValue(String raw) {
        if (raw == null || raw.isBlank()) {
            return 0L;
        }
        return Long.parseLong(raw.trim());
    }

    private static String text(String raw) {
        return raw == null ? "" : raw;
    }
}
