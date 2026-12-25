package com.exchange.history;

import java.util.List;

/**
 * 历史库表结构（幂等 DDL）。
 *
 * <p>设计要点：</p>
 * <ul>
 *   <li>每张表都带指定时间戳 + 按天分区，便于按时间范围裁剪分区；</li>
 *   <li>{@code mf_order} / {@code order_history} / {@code mf_trade} / {@code mf_reject} /
 *       {@code mf_funds_flow} 用
 *       {@code DEDUP UPSERT KEYS} 做幂等：ILP 批次重发不会产生重复行；委托状态更新以
 *       {@code (created_at, order_id)} 覆盖同一行；</li>
 *   <li>{@code mf_kline} / {@code mf_kline_anchor} 是行情服务内存聚合后的多周期 K 线快照与
 *       续算锚点：同一 bucket 按 {@code (bucket_start, symbol, bar_interval)} 覆盖写，锚点以
 *       固定时间戳 {@code anchor_key} 作 DEDUP 键实现按 {@code (symbol, interval)} 覆盖；</li>
 *   <li>{@code mf_kline_1m} 是视图（不落盘、永远最新）：由 {@code mf_trade} 按分钟聚合，
 *       需要 K 线时可直接查（与物化快照 {@code mf_kline} 互补）。</li>
 * </ul>
 */
public final class HistorySchema {

    private static final List<String> DDL = List.of(
            "create table if not exists " + HistoryTables.TRADE + " ("
                    + " executed_at timestamp,"
                    + " trade_id long,"
                    + " symbol symbol,"
                    + " taker_side symbol,"
                    + " price long,"
                    + " quantity long,"
                    + " amount long,"
                    + " taker_order_id long,"
                    + " maker_order_id long"
                    + ") timestamp(executed_at) partition by day"
                    + " dedup upsert keys(executed_at, trade_id)",

            "create table if not exists " + HistoryTables.ORDER_HISTORY + " ("
                    + " created_at timestamp,"
                    + " order_id long,"
                    + " user_id long,"
                    + " symbol symbol,"
                    + " side symbol,"
                    + " status symbol,"
                    + " price long,"
                    + " quantity long,"
                    + " filled_quantity long,"
                    + " remaining_quantity long,"
                    + " updated_at timestamp"
                    + ") timestamp(created_at) partition by day"
                    + " dedup upsert keys(created_at, order_id)",

            "create table if not exists " + HistoryTables.ORDER + " ("
                    + " created_at timestamp,"
                    + " order_id long,"
                    + " user_id long,"
                    + " symbol symbol,"
                    + " side symbol,"
                    + " status symbol,"
                    + " price long,"
                    + " quantity long,"
                    + " filled_quantity long,"
                    + " remaining_quantity long,"
                    + " updated_at timestamp"
                    + ") timestamp(created_at) partition by day"
                    + " dedup upsert keys(created_at, order_id)",

            "create table if not exists " + HistoryTables.REJECT + " ("
                    + " failed_at timestamp,"
                    + " order_id long,"
                    + " user_id long,"
                    + " symbol symbol,"
                    + " side symbol,"
                    + " reason symbol,"
                    + " price long,"
                    + " quantity long"
                    + ") timestamp(failed_at) partition by day"
                    + " dedup upsert keys(failed_at, order_id)",

            "create table if not exists " + HistoryTables.FUNDS_FLOW + " ("
                    + " occurred_at timestamp,"
                    + " event_id long,"
                    + " user_id long,"
                    + " account symbol,"
                    + " op symbol,"
                    + " order_id long,"
                    + " trade_id long,"
                    + " amount long,"
                    + " available_after long,"
                    + " frozen_after long"
                    + ") timestamp(occurred_at) partition by day"
                    + " dedup upsert keys(occurred_at, event_id)",

            /*
             * K 线快照表（多周期）：由 marketdata 服务按刷新间隔批量写入（ILP），
             * 同一 bucket 后写覆盖，按 (bucket_start, symbol, bar_interval) 幂等。
             * source_slot / source_position 是行情消息的消费水位（重投去重）。
             */
            "create table if not exists " + HistoryTables.KLINE + " ("
                    + " bucket_start timestamp,"
                    + " symbol symbol,"
                    + " symbol_id long,"
                    + " bar_interval symbol,"
                    + " open_price long,"
                    + " high_price long,"
                    + " low_price long,"
                    + " close_price long,"
                    + " volume long,"
                    + " amount long,"
                    + " trade_count long,"
                    + " source_slot int,"
                    + " source_position long,"
                    + " updated_at timestamp"
                    + ") timestamp(bucket_start) partition by day"
                    + " dedup upsert keys(bucket_start, symbol, bar_interval)",

            /*
             * K 线锚点表：每个 (symbol, interval) 一行，记录已计算到的最新 bucket。
             * 指定时间戳 anchor_key 固定为 KLINE_ANCHOR_TS_MICROS（与 checkpoint 表同理），
             * 让 (symbol, bar_interval) 成为实际主键；updated_at 记录真实写入时间。
             */
            "create table if not exists " + HistoryTables.KLINE_ANCHOR + " ("
                    + " anchor_key timestamp,"
                    + " symbol symbol,"
                    + " symbol_id long,"
                    + " bar_interval symbol,"
                    + " bucket_start timestamp,"
                    + " updated_at timestamp"
                    + ") timestamp(anchor_key) partition by day"
                    + " dedup upsert keys(anchor_key, symbol, bar_interval)",

            /*
             * Aeron Archive 回放位点表：每个源 Stream（1300+N / 1400+N / 1600）一行。
             * 指定时间戳 ts 按 stream_id 固定（历史库写入端用固定微秒构造），
             * 以 (ts, stream_id) 做 DEDUP UPSERT：位点更新覆盖同一行，不产生多行。
             * updated_at 是真实更新时间，仅用于观测。
             */
            "create table if not exists " + HistoryTables.AERON_CHECKPOINT + " ("
                    + " ts timestamp,"
                    + " stream_id symbol,"
                    + " kind symbol,"
                    + " recording_id long,"
                    + " position long,"
                    + " updated_at timestamp"
                    + ") timestamp(ts) partition by day"
                    + " dedup upsert keys(ts, stream_id)",

            "create view if not exists " + HistoryTables.KLINE_1M + " as ("
                    + " select symbol,"
                    + " timestamp_floor('1m', executed_at) as bucket,"
                    + " first(price) as open_price,"
                    + " max(price) as high_price,"
                    + " min(price) as low_price,"
                    + " last(price) as close_price,"
                    + " sum(quantity) as volume,"
                    + " sum(amount) as amount,"
                    + " count() as trade_count"
                    + " from " + HistoryTables.TRADE
                    + " group by symbol, bucket)");

    private HistorySchema() {
    }

    public static List<String> ddl() {
        return DDL;
    }

    /** 建表/建视图（幂等），失败抛 {@link QuestDbException}。 */
    public static void ensure(QuestDbConfig config) {
        try (PgWireClient client = PgWireClient.connect(config)) {
            for (String sql : DDL) {
                client.execute(sql);
            }
        }
    }
}
