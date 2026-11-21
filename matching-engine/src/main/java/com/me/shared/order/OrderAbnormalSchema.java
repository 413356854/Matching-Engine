package com.me.shared.order;

/**
 * QuestDB 异常订单表 {@code ord_abnormal} 的建表语句。
 *
 * <p>写入方是币币模块（下单 Kafka producer 的异步失败回调），查询方是 admin 的
 * 异常订单后台。DDL 放在 shared 中，避免其中一方依赖另一方的 schema 常量。
 */
public final class OrderAbnormalSchema {

    public static final String CREATE_TABLE_SQL = """
            CREATE TABLE IF NOT EXISTS ord_abnormal (
                order_id LONG,
                request_id STRING,
                user_id SYMBOL INDEX CAPACITY 65536,
                symbol SYMBOL INDEX CAPACITY 1024,
                side SYMBOL,
                type SYMBOL,
                price LONG,
                quantity LONG,
                amount LONG,
                price_scale INT,
                quantity_scale INT,
                quote_scale INT,
                error STRING,
                failed_at TIMESTAMP,
                archived_at TIMESTAMP
            ) TIMESTAMP(failed_at) PARTITION BY DAY WAL
            """;

    private OrderAbnormalSchema() {
    }
}
