package com.exchange.history;

/** 历史库对象名；{@code mf_trade} 由成交专用流写入，{@code order_history} 为委托终态历史表。 */
public final class HistoryTables {

    public static final String TRADE = "mf_trade";
    public static final String ORDER = "mf_order";
    /** 委托完结后的终态历史（由 order-slot-N-history-aeron 消费写入）。 */
    public static final String ORDER_HISTORY = "order_history";
    public static final String REJECT = "mf_reject";
    public static final String FUNDS_FLOW = "mf_funds_flow";
    /** 内存聚合后批量落库的 K 线快照（多周期），由 marketdata 服务的刷新线程写入。 */
    public static final String KLINE = "mf_kline";
    /** K 线锚点：每个 (symbol, interval) 一行，记录已计算到的最新 bucket。 */
    public static final String KLINE_ANCHOR = "mf_kline_anchor";
    public static final String KLINE_1M = "mf_kline_1m";
    /** Aeron Archive 回放位点（每个源 Stream 一行，upsert 覆盖）。 */
    public static final String AERON_CHECKPOINT = "aeron_checkpoint";

    private HistoryTables() {
    }
}
