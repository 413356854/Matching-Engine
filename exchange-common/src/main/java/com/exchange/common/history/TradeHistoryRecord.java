package com.exchange.common.history;

/**
 * 撮合成交记录：每次撮合产生一笔成交时由 Order Slot 生成，经成交专用流
 * {@code order-slot-N-trade-aeron} 发往 history 模块并写入 {@code mf_trade}。
 *
 * <p>一笔成交同时属于吃单方和挂单方，因此每笔 tradeId 只产生一条记录，包含双方
 * orderId；{@code amount = price × quantity}，{@code executedAtMicros} 为稳定成交时间。</p>
 */
public record TradeHistoryRecord(
        long tradeId,
        int symbolId,
        long price,
        long quantity,
        long amount,
        long takerOrderId,
        long makerOrderId,
        byte takerSide,
        long executedAtMicros) {
}
