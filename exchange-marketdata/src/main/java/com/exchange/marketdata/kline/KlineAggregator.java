package com.exchange.marketdata.kline;

import com.exchange.common.kline.Kline;
import com.exchange.common.kline.KlineInterval;
import com.exchange.common.market.MarketDataTick;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ConcurrentHashMap;

/**
 * 按 {@code (symbolId, interval)} 维护当前 K 线的聚合器（移植自 Matching Engine 行情模块）。
 *
 * <p>聚合器只持有内存状态，不接触 QuestDB：调用方在一批行情计算成功后
 * {@link #commit(Kline)}。K 线由后台线程按固定间隔异步落库，因此内存状态最多领先
 * 持久化结果一个刷新间隔；进程崩溃会丢失这段未刷新的增量（设计取舍）。</p>
 *
 * <p>同一 symbol 的行情由同一个 Order Slot 按顺序产生并单线程消费，因此单条 K 线的
 * “读当前值 → 计算 → 提交”在调用方是串行的；这里仍用 {@link ConcurrentHashMap}
 * 保证跨线程可见性。</p>
 *
 * <p>价格与成交量都是交易对最小单位的整数。</p>
 */
public final class KlineAggregator {

    private final List<KlineInterval> intervals;
    private final ConcurrentHashMap<Key, Kline> current = new ConcurrentHashMap<>();

    public KlineAggregator(List<KlineInterval> intervals) {
        if (intervals == null || intervals.isEmpty()) {
            throw new IllegalArgumentException("at least one kline interval is required");
        }
        this.intervals = List.copyOf(intervals);
    }

    /** 需要聚合的周期，按配置顺序。 */
    public List<KlineInterval> intervals() {
        return intervals;
    }

    /** 当前内存中的 K 线；进程刚启动或尚未处理过该 symbol 时为 {@code null}。 */
    public Kline current(int symbolId, KlineInterval interval) {
        return current.get(new Key(symbolId, interval));
    }

    /** 一批行情计算成功后提交内存状态；落库由后台刷新线程异步完成。 */
    public void commit(Kline kline) {
        current.put(new Key(kline.symbolId(), kline.interval()), kline);
    }

    /**
     * 计算行情对应的下一个快照，不修改状态。
     *
     * <p>行情进入新 bucket 且存在上一根 K 线时，新 K 线的 open 取上一根的 close；只有新线
     * 第一根（{@code currentCandle} 为空）才以行情 open 开盘。
     *
     * @param currentCandle 当前 K 线，可为 {@code null}（新 symbol / 新 bucket）
     * @return 下一个快照；行情早于当前 bucket（迟到行情）时返回 {@code null}
     */
    public Kline next(
            Kline currentCandle,
            MarketDataTick tick,
            String symbol,
            KlineInterval interval,
            long bucketStartMicros,
            int slot,
            long position) {
        if (currentCandle == null) {
            return Kline.opened(tick, symbol, interval, bucketStartMicros, slot, position);
        }
        if (currentCandle.bucketStartMicros() < bucketStartMicros) {
            // 续线：新柱子以上一根的 close 作为 open，价格序列首尾相接。
            return Kline.opened(
                    tick, symbol, interval, bucketStartMicros,
                    currentCandle.closePrice(), slot, position);
        }
        if (currentCandle.bucketStartMicros() > bucketStartMicros) {
            return null;
        }
        // 同毫秒 / 同 timestampMicros 的行情按消费到达顺序更新，不用时间比较决定 close。
        return currentCandle.updated(tick, slot, position);
    }

    /**
     * 把一根已完成的基准周期线合并进更高周期。
     *
     * <p>逐条行情只更新基准周期（通常为 1m）；基准线完成后由调用方按周期调用本方法。
     * 合并规则与逐条更新等价：同 bucket 累加量 / 额 / 笔数并更新 high / low / close；
     * 事件进入新 bucket 时以上一根的 close 作为 open，再用基准线的 OHLC 扩展 high / low。
     * {@code currentCandle} 晚于目标 bucket（迟到基准线）时返回 {@code null}。
     *
     * @param currentCandle 高周期当前 K 线，可为 {@code null}（新周期 / 首次聚合）
     * @param baseBar       已完成的基准周期线，作为聚合输入
     * @param interval      高周期
     * @param bucketStartMicros 基准线所在的周期 bucket
     * @param slot          基准线最后一条行情消息的 Order Slot（写入高周期水位）
     * @param position      基准线最后一条行情消息的 Aeron 位置
     */
    public Kline mergeBaseBar(
            Kline currentCandle,
            Kline baseBar,
            KlineInterval interval,
            long bucketStartMicros,
            int slot,
            long position) {
        if (currentCandle == null) {
            return new Kline(
                    baseBar.symbolId(),
                    baseBar.symbol(),
                    interval,
                    bucketStartMicros,
                    baseBar.openPrice(),
                    baseBar.highPrice(),
                    baseBar.lowPrice(),
                    baseBar.closePrice(),
                    baseBar.volume(),
                    baseBar.amount(),
                    baseBar.tradeCount(),
                    slot,
                    position);
        }
        if (currentCandle.bucketStartMicros() > bucketStartMicros) {
            return null;
        }
        if (currentCandle.bucketStartMicros() < bucketStartMicros) {
            long open = currentCandle.closePrice();
            return new Kline(
                    baseBar.symbolId(),
                    baseBar.symbol(),
                    interval,
                    bucketStartMicros,
                    open,
                    Math.max(open, baseBar.highPrice()),
                    Math.min(open, baseBar.lowPrice()),
                    baseBar.closePrice(),
                    baseBar.volume(),
                    baseBar.amount(),
                    baseBar.tradeCount(),
                    slot,
                    position);
        }
        return new Kline(
                currentCandle.symbolId(),
                currentCandle.symbol(),
                interval,
                currentCandle.bucketStartMicros(),
                currentCandle.openPrice(),
                Math.max(currentCandle.highPrice(), baseBar.highPrice()),
                Math.min(currentCandle.lowPrice(), baseBar.lowPrice()),
                baseBar.closePrice(),
                Math.addExact(currentCandle.volume(), baseBar.volume()),
                Math.addExact(currentCandle.amount(), baseBar.amount()),
                Math.addExact(currentCandle.tradeCount(), baseBar.tradeCount()),
                slot,
                position);
    }

    /**
     * 当前 K 线之后、{@code bucketStartMicros} 之前没有成交的 bucket 的平线 K 线。
     *
     * <p>每根平线的 OHLC 都沿用上一根的收盘价，量 / 额 / 笔数为 0；{@code current} 为空或
     * 不早于目标 bucket 时返回空列表。
     */
    public List<Kline> flatsUntil(
            Kline current,
            KlineInterval interval,
            long bucketStartMicros,
            int slot,
            long position) {
        if (current == null || current.bucketStartMicros() >= bucketStartMicros) {
            return List.of();
        }
        List<Kline> flats = new ArrayList<>();
        long cursor = interval.nextBucket(current.bucketStartMicros());
        while (cursor < bucketStartMicros) {
            flats.add(Kline.flat(
                    current.symbolId(),
                    current.symbol(),
                    interval,
                    cursor,
                    current.closePrice(),
                    slot,
                    position));
            cursor = interval.nextBucket(cursor);
        }
        return flats;
    }

    /** 清空内存状态；管理端清空 K 线后调用，避免内存领先于已删除的持久化数据。 */
    public void clear() {
        current.clear();
    }

    private record Key(int symbolId, KlineInterval interval) {
    }
}
