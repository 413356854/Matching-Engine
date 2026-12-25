package com.exchange.marketdata.vo;

import com.exchange.common.kline.KlineInterval;
import com.exchange.common.market.Side;
import com.exchange.marketdata.trade.TradeRecord;

/**
 * 最新成交视图（移植自 Matching Engine 行情模块的 TradeView）：对外暴露的一笔成交快照。
 *
 * <p>价格、数量、金额都是交易对最小单位的整数；{@code takerSide} 是吃单方向
 * （BUY / SELL，历史数据缺失时为 {@code null}）；{@code executedAt} 为成交时间
 * （ISO-8601 UTC 字符串）。websocket 模块把它作为 {@code orderbook} 帧的 {@code trades}
 * 字段随盘口一起推送。</p>
 */
public record TradeView(
        long tradeId,
        String symbol,
        long price,
        long quantity,
        long amount,
        Side takerSide,
        String executedAt) {

    public static TradeView from(TradeRecord record, String symbol) {
        if (record == null) {
            throw new IllegalArgumentException("record must not be null");
        }
        return new TradeView(
                record.tradeId(),
                symbol,
                record.price(),
                record.quantity(),
                record.amount(),
                sideOf(record.takerSide()),
                KlineInterval.toInstant(record.executedAtMicros()).toString());
    }

    private static Side sideOf(byte code) {
        if (code == Side.BUY.code()) {
            return Side.BUY;
        }
        if (code == Side.SELL.code()) {
            return Side.SELL;
        }
        return null;
    }
}
