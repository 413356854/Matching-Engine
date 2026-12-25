package com.exchange.history;

import java.util.regex.Pattern;

/** 历史库只读查询：委托 / 成交 / 被拒 / 资金流水 / K 线。 */
public final class HistoryReader implements AutoCloseable {

    private static final Pattern INTERVAL = Pattern.compile("^(1m|5m|15m|30m|1h|4h|1d)$");

    private final PgWireClient client;

    private HistoryReader(PgWireClient client) {
        this.client = client;
    }

    public static HistoryReader open(QuestDbConfig config) {
        return new HistoryReader(PgWireClient.connect(config));
    }

    public PgWireClient.ResultSet query(String sql) {
        return client.query(sql);
    }

    public PgWireClient.ResultSet tables() {
        return query("show tables");
    }

    public PgWireClient.ResultSet counts() {
        StringBuilder sql = new StringBuilder();
        appendCount(sql, HistoryTables.TRADE, true);
        appendCount(sql, HistoryTables.ORDER, false);
        appendCount(sql, HistoryTables.ORDER_HISTORY, false);
        appendCount(sql, HistoryTables.REJECT, false);
        appendCount(sql, HistoryTables.FUNDS_FLOW, false);
        return query(sql.toString());
    }

    private static void appendCount(StringBuilder sql, String table, boolean first) {
        if (!first) {
            sql.append(" union all ");
        }
        sql.append("select '").append(table).append("' as table_name, count() as row_count from ")
                .append(table);
    }

    public PgWireClient.ResultSet recentTrades(String symbol, int limit) {
        String where = symbol == null || symbol.isBlank()
                ? "" : " where symbol = " + PgWireClient.literal(symbol);
        return query("select executed_at, symbol, taker_side, price, quantity, amount,"
                + " taker_order_id, maker_order_id from " + HistoryTables.TRADE
                + where + " order by executed_at desc limit " + clampLimit(limit));
    }

    public PgWireClient.ResultSet ordersOf(long userId, int limit) {
        return query("select created_at, updated_at, order_id, user_id, symbol, side, status,"
                + " price, quantity, filled_quantity, remaining_quantity from " + HistoryTables.ORDER
                + " where user_id = " + userId
                + " order by created_at desc limit " + clampLimit(limit));
    }

    public PgWireClient.ResultSet rejectsOf(long userId, int limit) {
        return query("select failed_at, order_id, user_id, symbol, side, reason, price, quantity"
                + " from " + HistoryTables.REJECT + " where user_id = " + userId
                + " order by failed_at desc limit " + clampLimit(limit));
    }

    /** 已完结委托历史（order_history），按进入终态的时间倒序。 */
    public PgWireClient.ResultSet orderHistoryOf(long userId, int limit) {
        return query("select created_at, updated_at, order_id, user_id, symbol, side, status,"
                + " price, quantity, filled_quantity, remaining_quantity from "
                + HistoryTables.ORDER_HISTORY
                + " where user_id = " + userId
                + " order by updated_at desc limit " + clampLimit(limit));
    }

    public PgWireClient.ResultSet fundsFlowOf(long userId, int limit) {
        return query("select occurred_at, user_id, account, op, amount, available_after,"
                + " frozen_after, order_id, trade_id from " + HistoryTables.FUNDS_FLOW
                + " where user_id = " + userId
                + " order by occurred_at desc limit " + clampLimit(limit));
    }

    /** Aeron Archive 回放位点（每个源历史 Stream 一行）。 */
    public PgWireClient.ResultSet aeronCheckpoints() {
        return query("select stream_id, kind, recording_id, position, updated_at from "
                + HistoryTables.AERON_CHECKPOINT + " order by stream_id");
    }

    /** 分钟级 K 线（对其他周期用 {@link #query(String)} 传自定义 timestamp_floor）。 */
    public PgWireClient.ResultSet klines(String symbol, String interval, int limit) {
        String floor = INTERVAL.matcher(interval == null ? "" : interval).matches() ? interval : "1m";
        String where = symbol == null || symbol.isBlank()
                ? "" : " where symbol = " + PgWireClient.literal(symbol);
        return query("select timestamp_floor('" + floor + "', executed_at) as bucket,"
                + " first(price) as open_price, max(price) as high_price,"
                + " min(price) as low_price, last(price) as close_price,"
                + " sum(quantity) as volume, sum(amount) as amount, count() as trade_count"
                + " from " + HistoryTables.TRADE + where
                + " group by bucket order by bucket desc limit " + clampLimit(limit));
    }

    private static int clampLimit(int limit) {
        return Math.max(1, Math.min(limit, 10_000));
    }

    @Override
    public void close() {
        client.close();
    }
}
