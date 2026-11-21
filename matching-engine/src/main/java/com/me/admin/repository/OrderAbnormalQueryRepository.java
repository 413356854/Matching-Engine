package com.me.admin.repository;

import com.me.admin.entity.OrderAbnormalRow;
import com.me.shared.order.OrderAbnormalSchema;
import com.me.shared.order.OrderSide;
import com.me.shared.order.OrderType;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Calendar;
import java.util.List;
import java.util.TimeZone;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;

/**
 * 异常订单查询（admin 只读）。
 *
 * <p>数据由币币模块在下单 Kafka producer 的异步失败回调中写入 QuestDB
 * {@code ord_abnormal}；admin 只负责后台查询，不参与写入。
 */
@Repository
public class OrderAbnormalQueryRepository {

    private final JdbcTemplate jdbcTemplate;
    private volatile boolean tableReady;

    public OrderAbnormalQueryRepository(
            @Qualifier("questDbJdbcTemplate") JdbcTemplate jdbcTemplate) {
        this.jdbcTemplate = jdbcTemplate;
    }

    /**
     * 查询异常订单，按失败时间倒序（最新在前）。
     *
     * @param userId 用户 ID；{@code null} 表示不筛选
     * @param symbol 交易对（大写）；{@code null} 表示不筛选
     * @param limit  1..1000，超出范围会被夹到边界值
     */
    public List<OrderAbnormalRow> find(Long userId, String symbol, int limit) {
        ensureTable();
        int safeLimit = Math.max(1, Math.min(limit, 1000));
        StringBuilder sql = new StringBuilder("""
                SELECT order_id, request_id, user_id, symbol, side, type, price, quantity,
                       amount, price_scale, quantity_scale, quote_scale, error, failed_at
                FROM ord_abnormal
                """);
        List<String> conditions = new ArrayList<>(2);
        List<Object> params = new ArrayList<>(2);
        if (userId != null) {
            conditions.add("user_id = ?");
            params.add(String.valueOf(userId));
        }
        if (symbol != null) {
            conditions.add("symbol = ?");
            params.add(symbol);
        }
        if (!conditions.isEmpty()) {
            sql.append(" WHERE ").append(String.join(" AND ", conditions));
        }
        sql.append(" ORDER BY failed_at DESC, order_id DESC LIMIT ").append(safeLimit);
        return jdbcTemplate.query(sql.toString(), OrderAbnormalQueryRepository::mapRow,
                params.toArray());
    }

    private static OrderAbnormalRow mapRow(ResultSet rs, int rowNum) throws SQLException {
        return new OrderAbnormalRow(
                rs.getLong("order_id"),
                rs.getString("request_id"),
                Long.parseLong(rs.getString("user_id")),
                rs.getString("symbol"),
                OrderSide.valueOf(rs.getString("side")),
                OrderType.valueOf(rs.getString("type")),
                rs.getLong("price"),
                rs.getLong("quantity"),
                rs.getLong("amount"),
                rs.getInt("price_scale"),
                rs.getInt("quantity_scale"),
                rs.getInt("quote_scale"),
                rs.getString("error"),
                readInstant(rs, "failed_at"));
    }

    /** QuestDB TIMESTAMP 语义是 UTC；显式用 UTC Calendar 读取，避免非 UTC 环境偏移。 */
    private static Instant readInstant(ResultSet rs, String column) throws SQLException {
        return rs.getTimestamp(column, Calendar.getInstance(TimeZone.getTimeZone("UTC")))
                .toInstant();
    }

    /**
     * 币币模块尚未产生过异常订单时表可能还不存在；查询前补建，避免后台直接报错。
     */
    private void ensureTable() {
        if (!tableReady) {
            jdbcTemplate.execute(OrderAbnormalSchema.CREATE_TABLE_SQL);
            tableReady = true;
        }
    }
}
