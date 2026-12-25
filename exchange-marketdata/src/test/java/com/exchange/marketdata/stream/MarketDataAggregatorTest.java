package com.exchange.marketdata.stream;

import static org.assertj.core.api.Assertions.assertThat;

import com.exchange.common.history.TradeHistoryRecord;
import com.exchange.common.market.MarketDataTick;
import java.util.List;
import org.junit.jupiter.api.Test;

class MarketDataAggregatorTest {

    private static TradeHistoryRecord trade(
            long tradeId, int symbolId, long price, long quantity, long atMicros) {
        return new TradeHistoryRecord(
                tradeId, symbolId, price, quantity, price * quantity,
                200L, 100L, (byte) 0, atMicros);
    }

    @Test
    void aggregatesOneBatchIntoOhlcTotalsUsingLastRecordTime() {
        List<TradeHistoryRecord> trades = List.of(
                trade(1L, 1, 100L, 2L, 1_000L),
                trade(2L, 1, 102L, 3L, 1_001L),
                trade(3L, 1, 99L, 1L, 1_002L),
                trade(4L, 1, 101L, 4L, 1_003L));

        List<MarketDataTick> ticks = MarketDataAggregator.aggregate(trades);

        assertThat(ticks).containsExactly(new MarketDataTick(
                1, 1_003L,
                100L, 102L, 99L, 101L,
                10L, 1_009L, 4));
    }

    @Test
    void splitsMultiSymbolBatchIntoOneTickPerSymbolWithItsOwnLastTime() {
        List<TradeHistoryRecord> trades = List.of(
                trade(1L, 2, 20L, 5L, 1_000L),
                trade(2L, 1, 100L, 1L, 1_001L),
                trade(3L, 2, 25L, 5L, 1_002L),
                trade(4L, 1, 90L, 2L, 1_003L));

        List<MarketDataTick> ticks = MarketDataAggregator.aggregate(trades);

        assertThat(ticks).containsExactly(
                new MarketDataTick(2, 1_002L, 20L, 25L, 20L, 25L, 10L, 225L, 2),
                new MarketDataTick(1, 1_003L, 100L, 100L, 90L, 90L, 3L, 280L, 2));
    }

    @Test
    void returnsEmptyListForEmptyBatch() {
        assertThat(MarketDataAggregator.aggregate(List.of())).isEmpty();
        assertThat(MarketDataAggregator.aggregate(null)).isEmpty();
    }
}
