package com.exchange.history;

import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.stream.Collectors;

/**
 * 账户资金流水查询实现：按 {@link HistoryFundsFlowQuery} 拼装 SQL，经 PG 线协议查询 QuestDB
 * {@code mf_funds_flow} 表，返回分页结果。
 *
 * <p>SQL 只由已校验的数字参数、枚举白名单内的 op 名称和经过
 * {@link PgWireClient#literal} 转义的字符串拼装，不接受任意 SQL 片段。每次查询新建一条
 * PG 连接（HTTP 处理线程并发安全），查询结束即关闭。</p>
 */
public final class HistoryFundsFlowQueryService implements HistoryFundsFlowQueryPort {

    private final QuestDbConfig config;

    public HistoryFundsFlowQueryService(QuestDbConfig config) {
        if (config == null) {
            throw new IllegalArgumentException("config must not be null");
        }
        this.config = config;
    }

    @Override
    public HistoryFundsFlowPage query(HistoryFundsFlowQuery query) {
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
        String storedAccount = resolveStoredAccount(config, query.account());
        String where = buildWhere(query, storedAccount);
        try (PgWireClient client = PgWireClient.connect(config)) {
            long total = HistoryOrderQueryService.parseCount(client.query(buildCountSql(where)));
            if (total == 0L || offset >= total) {
                return new HistoryFundsFlowPage(List.of(), query.page(), query.size(), total);
            }
            List<HistoryFundsFlowItem> items = parseItems(
                    client.query(buildPageSql(where, offset, upper)));
            return new HistoryFundsFlowPage(items, query.page(), query.size(), total);
        }
    }

    /** 把用户输入的币种账户名映射到 {@code mf_funds_flow.account} 中存储的名称。 */
    static String resolveStoredAccount(QuestDbConfig config, String raw) {
        if (raw == null || raw.isBlank()) {
            return null;
        }
        String trimmed = raw.trim();
        for (String stored : config.accounts().values()) {
            if (stored != null && stored.equalsIgnoreCase(trimmed)) {
                return stored;
            }
        }
        return trimmed.toUpperCase(Locale.ROOT);
    }

    static boolean userFiltered(HistoryFundsFlowQuery query) {
        return query.scope() == HistoryFundsFlowQuery.Scope.USER || query.userId() > 0L;
    }

    static String buildWhere(HistoryFundsFlowQuery query, String storedAccount) {
        List<String> clauses = new ArrayList<>();
        if (userFiltered(query)) {
            clauses.add("user_id = " + query.userId());
        }
        if (storedAccount != null) {
            clauses.add("account = " + PgWireClient.literal(storedAccount));
        }
        if (!query.ops().isEmpty()) {
            clauses.add("op in (" + query.ops().stream()
                    .map(PgWireClient::literal)
                    .collect(Collectors.joining(", ")) + ")");
        }
        if (query.orderId() != null) {
            clauses.add("order_id = " + query.orderId());
        }
        if (query.tradeId() != null) {
            clauses.add("trade_id = " + query.tradeId());
        }
        if (query.fromMicros() != null) {
            clauses.add("occurred_at >= cast(" + query.fromMicros() + " as timestamp)");
        }
        if (query.toMicros() != null) {
            clauses.add("occurred_at <= cast(" + query.toMicros() + " as timestamp)");
        }
        return clauses.isEmpty() ? "" : " where " + String.join(" and ", clauses);
    }

    static String buildCountSql(String where) {
        return "select count() from " + HistoryTables.FUNDS_FLOW + where;
    }

    static String buildPageSql(String where, long offset, long upper) {
        return "select event_id, user_id, account, op, order_id, trade_id, amount,"
                + " available_after, frozen_after,"
                + " cast(occurred_at as long) as occurred_at_micros"
                + " from " + HistoryTables.FUNDS_FLOW + where
                + " order by occurred_at desc, event_id desc"
                + " limit " + offset + ", " + upper;
    }

    static List<HistoryFundsFlowItem> parseItems(PgWireClient.ResultSet result) {
        if (result == null || result.rows().isEmpty()) {
            return List.of();
        }
        List<HistoryFundsFlowItem> items = new ArrayList<>(result.rows().size());
        for (List<String> row : result.rows()) {
            if (row.size() < 10) {
                continue;
            }
            try {
                items.add(new HistoryFundsFlowItem(
                        longValue(row.get(0)),
                        longValue(row.get(1)),
                        text(row.get(2)),
                        text(row.get(3)),
                        longValue(row.get(4)),
                        longValue(row.get(5)),
                        longValue(row.get(6)),
                        longValue(row.get(7)),
                        longValue(row.get(8)),
                        longValue(row.get(9))));
            } catch (RuntimeException e) {
                throw new QuestDbException("invalid mf_funds_flow row: " + row, e);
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
