package com.exchange.common.kline;

import com.exchange.common.market.MarketDataTick;

/**
 * 一条 K 线快照（移植自 Matching Engine 行情模块，输入改为本项目的
 * {@link MarketDataTick}，水位改为 Order Slot + Aeron 消息位置）。
 *
 * <p>按后台刷新批次重新计算完整快照写入 QuestDB（同一 bucket 只写最终快照），
 * {@code (bucketStartMicros, symbol, interval)} 是幂等键；{@code sourceSlot/sourcePosition}
 * 记录已聚合到的最后一条行情消息，用于重投去重与进程重启后从 QuestDB 续算。</p>
 *
 * <p>{@code open/high/low/close}、{@code volume}、{@code amount} 都是交易对最小单位的整数。</p>
 */
public record Kline(
        int symbolId,
        String symbol,
        KlineInterval interval,
        long bucketStartMicros,
        long openPrice,
        long highPrice,
        long lowPrice,
        long closePrice,
        long volume,
        long amount,
        long tradeCount,
        int sourceSlot,
        long sourcePosition) {

    /**
     * 新 bucket 的第一条行情，{@code openPrice} 由调用方指定（续线取上一根 K 线的 close）。
     *
     * <p>high/low 同时覆盖 open 与行情自身的高低，保证 OHLC 始终有效（如上一根 close 高于
     * 首条行情的 high 时 low 不会高于 open）。成交量 / 额 / 笔数取自该条聚合行情。</p>
     */
    public static Kline opened(
            MarketDataTick tick,
            String symbol,
            KlineInterval interval,
            long bucketStartMicros,
            long openPrice,
            int slot,
            long position) {
        return new Kline(
                tick.symbolId(),
                symbol,
                interval,
                bucketStartMicros,
                openPrice,
                Math.max(openPrice, tick.highPrice()),
                Math.min(openPrice, tick.lowPrice()),
                tick.closePrice(),
                tick.totalQuantity(),
                tick.totalAmount(),
                tick.tradeCount(),
                slot,
                position);
    }

    /** 新线的第一根 K 线：没有上一根 close，open 取该条行情的第一笔成交价。 */
    public static Kline opened(
            MarketDataTick tick,
            String symbol,
            KlineInterval interval,
            long bucketStartMicros,
            int slot,
            long position) {
        return opened(tick, symbol, interval, bucketStartMicros, tick.openPrice(), slot, position);
    }

    /**
     * 没有成交的 bucket：OHLC 全部沿用上一根 K 线的收盘价，量 / 额 / 笔数为 0。
     *
     * <p>{@code sourceSlot/sourcePosition} 记录触发补线的行情消息，重投时与其它快照一样
     * 参与幂等判断。</p>
     */
    public static Kline flat(
            int symbolId,
            String symbol,
            KlineInterval interval,
            long bucketStartMicros,
            long price,
            int slot,
            long position) {
        return new Kline(
                symbolId,
                symbol,
                interval,
                bucketStartMicros,
                price,
                price,
                price,
                price,
                0L,
                0L,
                0L,
                slot,
                position);
    }

    /** 同一 bucket 的后续行情：high/low 取极值，close 取最新收盘价，量 / 额 / 笔数累加。 */
    public Kline updated(MarketDataTick tick, int slot, long position) {
        return new Kline(
                symbolId,
                symbol,
                interval,
                bucketStartMicros,
                openPrice,
                Math.max(highPrice, tick.highPrice()),
                Math.min(lowPrice, tick.lowPrice()),
                tick.closePrice(),
                Math.addExact(volume, tick.totalQuantity()),
                Math.addExact(amount, tick.totalAmount()),
                Math.addExact(tradeCount, tick.tradeCount()),
                slot,
                position);
    }

    /** 该快照是否已经包含指定 Slot 上的这条消息（重投 / 重启重放时跳过）。 */
    public boolean alreadyIncludes(int slot, long position) {
        return sourceSlot == slot && sourcePosition >= position;
    }
}
