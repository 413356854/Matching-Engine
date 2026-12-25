package com.exchange.common.market;

/**
 * 聚合后的一条行情：Order update 线程按一次入站批次内的成交记录集聚合得到
 * （同一交易对的开高低收、总数量、总金额与成交笔数）。
 *
 * <p>{@code timestampMicros} 取本批最后一条成交记录的 {@code executedAtMicros}；
 * 若一个批次内包含多个交易对，则每个交易对各自聚合成一条行情，并各取该交易对最后一条
 * 成交记录的时间。本类只描述行情数据本身，不包含 kline 逻辑。</p>
 */
public record MarketDataTick(
        int symbolId,
        long timestampMicros,
        long openPrice,
        long highPrice,
        long lowPrice,
        long closePrice,
        long totalQuantity,
        long totalAmount,
        int tradeCount) {
}
