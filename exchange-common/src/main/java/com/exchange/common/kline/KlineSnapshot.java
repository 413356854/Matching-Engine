package com.exchange.common.kline;

/**
 * K 线实时推送快照（marketdata 模块 → websocket 模块，{@code kline-aeron}，默认 Stream 1900）。
 *
 * <p>只携带交易对 ID、周期与价格 / 量 / 额 / 笔数，不包含 symbol 名称字符串与落库水位，
 * 由 websocket 侧用自身交易对目录解析 symbol 后随盘口帧下发给交易页。字段含义与
 * {@link Kline} 一致；价格、数量、金额都是交易对最小单位的整数。</p>
 */
public record KlineSnapshot(
        int symbolId,
        KlineInterval interval,
        long bucketStartMicros,
        long openPrice,
        long highPrice,
        long lowPrice,
        long closePrice,
        long volume,
        long amount,
        long tradeCount) {

    public KlineSnapshot {
        if (symbolId <= 0) {
            throw new IllegalArgumentException("symbolId must be > 0: " + symbolId);
        }
        if (interval == null) {
            throw new IllegalArgumentException("interval must not be null");
        }
        if (bucketStartMicros <= 0L) {
            throw new IllegalArgumentException(
                    "bucketStartMicros must be > 0: " + bucketStartMicros);
        }
    }

    /** 从内存 K 线快照构造推送快照。 */
    public static KlineSnapshot from(Kline kline) {
        if (kline == null) {
            throw new IllegalArgumentException("kline must not be null");
        }
        return new KlineSnapshot(
                kline.symbolId(),
                kline.interval(),
                kline.bucketStartMicros(),
                kline.openPrice(),
                kline.highPrice(),
                kline.lowPrice(),
                kline.closePrice(),
                kline.volume(),
                kline.amount(),
                kline.tradeCount());
    }
}
