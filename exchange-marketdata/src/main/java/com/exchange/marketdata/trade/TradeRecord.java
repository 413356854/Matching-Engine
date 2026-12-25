package com.exchange.marketdata.trade;

/**
 * 最近成交内存缓存中的一笔成交（移植自 Matching Engine 行情模块的 TradeRecord）。
 *
 * <p>价格、数量、金额都是交易对最小单位的整数；{@code takerSide} 为吃单方方向编码
 * （0=BUY，1=SELL），{@code executedAtMicros} 为成交时间（epoch 微秒）。成交明细的持久化
 * 仍由 history 服务写入 {@code mf_trade} 并提供历史查询，这里只服务实时推送与最新成交接口。</p>
 */
public record TradeRecord(
        long tradeId,
        int symbolId,
        long price,
        long quantity,
        long amount,
        byte takerSide,
        long executedAtMicros) {
}
