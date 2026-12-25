package com.exchange.common.market;

import java.util.List;

/**
 * 单个交易对的盘口只读快照（Order update 线程在批次撮合结束后生成）。
 *
 * <p>买盘按价格降序、卖盘按价格升序（买一 / 卖一在列表首位），最多包含撮合引擎配置的档位数。
 * 价格与数量均为交易对最小单位的整数；{@code version} 来自 {@code OrderBook} 的变更版本号，
 * 每次入档 / 出档 / 撮合减量都会递增。</p>
 */
public record OrderBookSnapshot(
        int symbolId,
        long version,
        long timestampMicros,
        List<Level> bids,
        List<Level> asks) {

    public OrderBookSnapshot {
        if (symbolId <= 0) {
            throw new IllegalArgumentException("symbolId must be > 0");
        }
        if (version < 0L) {
            throw new IllegalArgumentException("version must be >= 0");
        }
        if (timestampMicros < 0L) {
            throw new IllegalArgumentException("timestampMicros must be >= 0");
        }
        bids = bids == null ? List.of() : List.copyOf(bids);
        asks = asks == null ? List.of() : List.copyOf(asks);
    }

    /** 一个价格档位：同价挂单的聚合数量与订单数。 */
    public record Level(long price, long quantity, int orderCount) {

        public Level {
            if (price <= 0L) {
                throw new IllegalArgumentException("price must be > 0");
            }
            if (quantity < 0L) {
                throw new IllegalArgumentException("quantity must be >= 0");
            }
            if (orderCount < 0) {
                throw new IllegalArgumentException("orderCount must be >= 0");
            }
        }
    }

    /** 买一价；没有买盘时返回 {@code null}。 */
    public Long bestBid() {
        return bids.isEmpty() ? null : bids.get(0).price();
    }

    /** 卖一价；没有卖盘时返回 {@code null}。 */
    public Long bestAsk() {
        return asks.isEmpty() ? null : asks.get(0).price();
    }
}
