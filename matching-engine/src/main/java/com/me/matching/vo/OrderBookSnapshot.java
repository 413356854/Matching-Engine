package com.me.matching.vo;

import java.util.List;

/**
 * 单个交易对订单簿的完整内存快照。
 *
 * <p>{@code bids} / {@code asks} 保持价格梯的自然顺序（买盘价格降序、卖盘升序），
 * 每个档位内的挂单保持 FIFO 顺序。市价单按 IOC 处理，不挂单，因此快照中没有市价挂单。
 * {@code nextTradeId} 必须保存，保证 tradeId 不与历史成交重复。
 */
public record OrderBookSnapshot(
        String symbol,
        List<PriceLevelSnapshot> bids,
        List<PriceLevelSnapshot> asks,
        long nextTradeId) {
}
