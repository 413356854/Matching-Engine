package com.exchange.marketdata.stream;

import com.exchange.common.history.TradeHistoryRecord;
import com.exchange.common.market.MarketDataTick;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * 把 Order update 线程一次入站批次内产生的成交记录集聚合为行情。
 *
 * <p>聚合规则：按 {@code symbolId} 分组（保持首次出现顺序），同一交易对取本批第一笔成交价为
 * 开盘价、最后一笔成交价为收盘价、最高/最低成交价为高低价，累加总数量与总金额并统计成交笔数；
 * {@code timestampMicros} 取该交易对在本批中最后一条成交记录的 {@code executedAtMicros}。
 * 仅包含一个交易对的批次聚合为一条行情；跨交易对批次拆为每个交易对一条，避免不同交易对的
 * 价格混在同一根行情中。</p>
 */
public final class MarketDataAggregator {

    private MarketDataAggregator() {
    }

    /**
     * @param trades 本批成交记录（按撮合产生顺序）；空列表返回空列表
     * @return 每个交易对一条聚合行情，按交易对首次出现顺序排列
     */
    public static List<MarketDataTick> aggregate(List<TradeHistoryRecord> trades) {
        if (trades == null || trades.isEmpty()) {
            return List.of();
        }
        // 常见批次由同一条 Update Lane 产出（单 symbol）：直接累加，跳过 LinkedHashMap/Accumulator/ArrayList。
        TradeHistoryRecord first = trades.get(0);
        if (first == null) {
            throw new IllegalArgumentException("trade record must not be null");
        }
        int symbolId = first.symbolId();
        long openPrice = first.price();
        long highPrice = openPrice;
        long lowPrice = openPrice;
        long closePrice = openPrice;
        long totalQuantity = first.quantity();
        long totalAmount = first.amount();
        long timestampMicros = first.executedAtMicros();
        int tradeCount = 1;
        for (int i = 1, size = trades.size(); i < size; i++) {
            TradeHistoryRecord trade = trades.get(i);
            if (trade == null) {
                throw new IllegalArgumentException("trade record must not be null");
            }
            if (trade.symbolId() != symbolId) {
                return aggregateMultiSymbol(trades);
            }
            long price = trade.price();
            if (price > highPrice) {
                highPrice = price;
            }
            if (price < lowPrice) {
                lowPrice = price;
            }
            closePrice = price;
            totalQuantity = Math.addExact(totalQuantity, trade.quantity());
            totalAmount = Math.addExact(totalAmount, trade.amount());
            timestampMicros = trade.executedAtMicros();
            tradeCount++;
        }
        return List.of(new MarketDataTick(
                symbolId,
                timestampMicros,
                openPrice,
                highPrice,
                lowPrice,
                closePrice,
                totalQuantity,
                totalAmount,
                tradeCount));
    }

    private static List<MarketDataTick> aggregateMultiSymbol(List<TradeHistoryRecord> trades) {
        Map<Integer, Accumulator> bySymbol = new LinkedHashMap<>();
        for (TradeHistoryRecord trade : trades) {
            if (trade == null) {
                throw new IllegalArgumentException("trade record must not be null");
            }
            Accumulator accumulator = bySymbol.get(trade.symbolId());
            if (accumulator == null) {
                bySymbol.put(trade.symbolId(), new Accumulator(trade));
            } else {
                accumulator.add(trade);
            }
        }
        List<MarketDataTick> ticks = new ArrayList<>(bySymbol.size());
        for (Accumulator accumulator : bySymbol.values()) {
            ticks.add(accumulator.toTick());
        }
        return ticks;
    }

    private static final class Accumulator {

        private final int symbolId;
        private final long openPrice;
        private long highPrice;
        private long lowPrice;
        private long closePrice;
        private long totalQuantity;
        private long totalAmount;
        private long timestampMicros;
        private int tradeCount;

        private Accumulator(TradeHistoryRecord first) {
            this.symbolId = first.symbolId();
            this.openPrice = first.price();
            this.highPrice = first.price();
            this.lowPrice = first.price();
            this.closePrice = first.price();
            this.totalQuantity = first.quantity();
            this.totalAmount = first.amount();
            this.timestampMicros = first.executedAtMicros();
            this.tradeCount = 1;
        }

        private void add(TradeHistoryRecord trade) {
            long price = trade.price();
            if (price > highPrice) {
                highPrice = price;
            }
            if (price < lowPrice) {
                lowPrice = price;
            }
            closePrice = price;
            totalQuantity = Math.addExact(totalQuantity, trade.quantity());
            totalAmount = Math.addExact(totalAmount, trade.amount());
            timestampMicros = trade.executedAtMicros();
            tradeCount++;
        }

        private MarketDataTick toTick() {
            return new MarketDataTick(
                    symbolId,
                    timestampMicros,
                    openPrice,
                    highPrice,
                    lowPrice,
                    closePrice,
                    totalQuantity,
                    totalAmount,
                    tradeCount);
        }
    }
}
