package com.exchange.history;

import java.util.ArrayList;
import java.util.List;

/**
 * 成交记录查询实现：按 {@link HistoryTradeQuery} 拼装 SQL，经 PG 线协议查询 QuestDB
 * {@code mf_trade} 表，返回分页结果。
 *
 * <p>{@code mf_trade} 不含用户列；按 userId 过滤（{@code USER} 范围或 {@code ADMIN} 带 userId）
 * 时通过 {@code taker_order_id}/{@code maker_order_id} 左连接 {@code order_history.order_id}
 * 取得双方 {@code user_id}，匹配吃单方或挂单方，并额外返回用户角色（TAKER/MAKER）、
 * 用户方向（该用户在 order_history 中委托的 side）与用户自己的委托 ID。因此一条成交出现在
 * 用户成交列表中的前提是：该用户在这笔成交中的委托已经进入终态并写入 {@code order_history}
 * （FILLED/CANCELED/REJECTED）；仍在活动中的部分成交委托暂不归属到用户维度，但后台全量
 * 成交查询（不带 userId）不依赖 order_history，始终可见。</p>
 */
public final class HistoryTradeQueryService implements HistoryTradeQueryPort {

    private final QuestDbConfig config;

    public HistoryTradeQueryService(QuestDbConfig config) {
        if (config == null) {
            throw new IllegalArgumentException("config must not be null");
        }
        this.config = config;
    }

    @Override
    public HistoryTradePage query(HistoryTradeQuery query) {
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
        String storedSymbol = HistoryOrderQueryService.resolveStoredSymbol(config, query.symbol());
        String countSql = buildCountSql(query, storedSymbol);
        String pageSql = buildPageSql(query, storedSymbol, offset, upper);
        try (PgWireClient client = PgWireClient.connect(config)) {
            long total = HistoryOrderQueryService.parseCount(client.query(countSql));
            if (total == 0L || offset >= total) {
                return new HistoryTradePage(List.of(), query.page(), query.size(), total);
            }
            List<HistoryTradeItem> items = parseItems(client.query(pageSql));
            return new HistoryTradePage(items, query.page(), query.size(), total);
        }
    }

    static boolean userFiltered(HistoryTradeQuery query) {
        return query.scope() == HistoryTradeQuery.Scope.USER || query.userId() > 0L;
    }

    static String buildFrom(HistoryTradeQuery query) {
        if (!userFiltered(query)) {
            return " from " + HistoryTables.TRADE + " t";
        }
        return " from " + HistoryTables.TRADE + " t"
                + " left join " + HistoryTables.ORDER_HISTORY
                + " taker_oh on t.taker_order_id = taker_oh.order_id"
                + " left join " + HistoryTables.ORDER_HISTORY
                + " maker_oh on t.maker_order_id = maker_oh.order_id";
    }

    static String buildWhere(HistoryTradeQuery query, String storedSymbol) {
        List<String> clauses = new ArrayList<>();
        if (userFiltered(query)) {
            clauses.add("(taker_oh.user_id = " + query.userId()
                    + " or maker_oh.user_id = " + query.userId() + ")");
        }
        if (query.tradeId() != null) {
            clauses.add("t.trade_id = " + query.tradeId());
        }
        if (query.orderId() != null) {
            clauses.add("(t.taker_order_id = " + query.orderId()
                    + " or t.maker_order_id = " + query.orderId() + ")");
        }
        if (storedSymbol != null) {
            clauses.add("t.symbol = " + PgWireClient.literal(storedSymbol));
        }
        if (query.fromMicros() != null) {
            clauses.add("t.executed_at >= cast(" + query.fromMicros() + " as timestamp)");
        }
        if (query.toMicros() != null) {
            clauses.add("t.executed_at <= cast(" + query.toMicros() + " as timestamp)");
        }
        return clauses.isEmpty() ? "" : " where " + String.join(" and ", clauses);
    }

    static String buildCountSql(HistoryTradeQuery query, String storedSymbol) {
        return "select count()" + buildFrom(query) + buildWhere(query, storedSymbol);
    }

    static String buildPageSql(
            HistoryTradeQuery query, String storedSymbol, long offset, long upper) {
        StringBuilder sql = new StringBuilder(512);
        sql.append("select t.trade_id, t.symbol, t.taker_side, t.price, t.quantity, t.amount,")
                .append(" t.taker_order_id, t.maker_order_id,")
                .append(" cast(t.executed_at as long) as executed_at_micros");
        if (userFiltered(query)) {
            long userId = query.userId();
            sql.append(", case when taker_oh.user_id = ").append(userId)
                    .append(" then 'TAKER' else 'MAKER' end as user_role")
                    .append(", case when taker_oh.user_id = ").append(userId)
                    .append(" then taker_oh.side else maker_oh.side end as user_side")
                    .append(", case when taker_oh.user_id = ").append(userId)
                    .append(" then t.taker_order_id else t.maker_order_id end as user_order_id");
        }
        sql.append(buildFrom(query))
                .append(buildWhere(query, storedSymbol))
                .append(" order by t.executed_at desc, t.trade_id desc")
                .append(" limit ").append(offset).append(", ").append(upper);
        return sql.toString();
    }

    static List<HistoryTradeItem> parseItems(PgWireClient.ResultSet result) {
        if (result == null || result.rows().isEmpty()) {
            return List.of();
        }
        List<HistoryTradeItem> items = new ArrayList<>(result.rows().size());
        for (List<String> row : result.rows()) {
            if (row.size() < 9) {
                continue;
            }
            try {
                String role = row.size() >= 12 ? nullableText(row.get(9)) : null;
                String userSide = row.size() >= 12 ? nullableText(row.get(10)) : null;
                Long userOrderId = row.size() >= 12 ? nullableLong(row.get(11)) : null;
                items.add(new HistoryTradeItem(
                        longValue(row.get(0)),
                        text(row.get(1)),
                        text(row.get(2)),
                        longValue(row.get(3)),
                        longValue(row.get(4)),
                        longValue(row.get(5)),
                        longValue(row.get(6)),
                        longValue(row.get(7)),
                        longValue(row.get(8)),
                        role,
                        userSide,
                        userOrderId));
            } catch (RuntimeException e) {
                throw new QuestDbException("invalid mf_trade row: " + row, e);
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

    private static Long nullableLong(String raw) {
        if (raw == null || raw.isBlank()) {
            return null;
        }
        return Long.parseLong(raw.trim());
    }

    private static String text(String raw) {
        return raw == null ? "" : raw;
    }

    private static String nullableText(String raw) {
        return raw == null || raw.isBlank() ? null : raw;
    }
}
