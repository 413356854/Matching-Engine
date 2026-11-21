package com.me.currency.repository;

import com.me.shared.order.OrderAbnormalSchema;
import com.me.shared.order.OrderCommand;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.List;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.jdbc.core.BatchPreparedStatementSetter;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;

/**
 * 异常订单写入口（币币模块）：下单 Kafka producer 的异步失败回调把整批命令写入
 * QuestDB {@code ord_abnormal}。
 *
 * <p>异步失败无法判断记录是否已经写入 broker（可能已 append 但 ack 丢失），因此不重发，
 * 只留存记录；表不设 DEDUP，重复回调允许重复行。
 *
 * <p>写路径复用 admin 建立的 QuestDB 数据源（按 bean 名注入），但不依赖 admin 的仓库或
 * ingest 类；异常订单是低频补偿记录，直接走 JDBC batch。
 */
@Repository
public class OrderAbnormalRepository {

    private static final String INSERT_SQL = """
            INSERT INTO ord_abnormal
                (order_id, request_id, user_id, symbol, side, type, price, quantity, amount,
                 price_scale, quantity_scale, quote_scale, error, failed_at, archived_at)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """;

    private final JdbcTemplate jdbcTemplate;
    private volatile boolean tableReady;

    public OrderAbnormalRepository(
            @Qualifier("questDbJdbcTemplate") JdbcTemplate jdbcTemplate) {
        this.jdbcTemplate = jdbcTemplate;
    }

    /**
     * 写入一批投递失败的命令；不做去重。
     *
     * @param commands 失败批次中的命令，顺序保持不变
     * @param error    失败原因（已截断的字符串）
     * @param failedAt producer 回调报告失败的时间
     */
    public void insertBatch(List<OrderCommand> commands, String error, Instant failedAt) {
        if (commands.isEmpty()) {
            return;
        }
        ensureTable();
        Instant archivedAt = Instant.now();
        jdbcTemplate.batchUpdate(INSERT_SQL, new BatchPreparedStatementSetter() {
            @Override
            public void setValues(PreparedStatement ps, int i) throws SQLException {
                bind(ps, commands.get(i), error, failedAt, archivedAt);
            }

            @Override
            public int getBatchSize() {
                return commands.size();
            }
        });
    }

    private static void bind(PreparedStatement ps, OrderCommand command, String error,
                             Instant failedAt, Instant archivedAt) throws SQLException {
        ps.setLong(1, command.orderId());
        ps.setString(2, command.requestId());
        ps.setString(3, String.valueOf(command.userId()));
        ps.setString(4, command.symbol());
        ps.setString(5, command.side() == null ? null : command.side().name());
        ps.setString(6, command.type() == null ? null : command.type().name());
        ps.setLong(7, command.price());
        ps.setLong(8, command.quantity());
        ps.setLong(9, command.amount());
        ps.setInt(10, command.priceScale());
        ps.setInt(11, command.baseRawScale());
        ps.setInt(12, command.quoteRawScale());
        ps.setString(13, error);
        ps.setTimestamp(14, Timestamp.from(failedAt));
        ps.setTimestamp(15, Timestamp.from(archivedAt));
    }

    /** QuestDB 启动晚于应用时，首次写入前补建表。 */
    private void ensureTable() {
        if (!tableReady) {
            jdbcTemplate.execute(OrderAbnormalSchema.CREATE_TABLE_SQL);
            tableReady = true;
        }
    }
}
