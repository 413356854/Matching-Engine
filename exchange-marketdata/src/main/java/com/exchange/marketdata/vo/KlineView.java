package com.exchange.marketdata.vo;

import com.exchange.common.kline.Kline;
import com.exchange.common.kline.KlineInterval;
import com.exchange.common.kline.KlineSnapshot;

/**
 * K 线视图（移植自 Matching Engine 行情模块的 KlineView）：对外暴露的单条 K 线快照。
 *
 * <p>价格、数量、金额都是交易对最小单位的整数；{@code bucketStart} 是该 K 线周期的起点
 * （ISO-8601 UTC 字符串）。websocket 模块把它作为 {@code orderbook} 帧的 {@code klines}
 * 字段随盘口一起推送。</p>
 */
public record KlineView(
        String symbol,
        String interval,
        String bucketStart,
        long openPrice,
        long highPrice,
        long lowPrice,
        long closePrice,
        long volume,
        long amount,
        long tradeCount) {

    public static KlineView from(KlineSnapshot snapshot, String symbol) {
        if (snapshot == null) {
            throw new IllegalArgumentException("snapshot must not be null");
        }
        return new KlineView(
                symbol,
                snapshot.interval().label(),
                KlineInterval.toInstant(snapshot.bucketStartMicros()).toString(),
                snapshot.openPrice(),
                snapshot.highPrice(),
                snapshot.lowPrice(),
                snapshot.closePrice(),
                snapshot.volume(),
                snapshot.amount(),
                snapshot.tradeCount());
    }

    public static KlineView from(Kline kline, String symbol) {
        if (kline == null) {
            throw new IllegalArgumentException("kline must not be null");
        }
        return new KlineView(
                symbol,
                kline.interval().label(),
                KlineInterval.toInstant(kline.bucketStartMicros()).toString(),
                kline.openPrice(),
                kline.highPrice(),
                kline.lowPrice(),
                kline.closePrice(),
                kline.volume(),
                kline.amount(),
                kline.tradeCount());
    }
}
