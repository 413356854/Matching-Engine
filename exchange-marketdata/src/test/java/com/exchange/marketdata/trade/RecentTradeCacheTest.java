package com.exchange.marketdata.trade;

import static org.assertj.core.api.Assertions.assertThat;

import com.exchange.common.history.TradeHistoryRecord;
import com.exchange.common.market.Side;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;

class RecentTradeCacheTest {

    private static TradeHistoryRecord record(
            long tradeId, int symbolId, long price, long quantity, Side side, long at) {
        return new TradeHistoryRecord(
                tradeId, symbolId, price, quantity, price * quantity,
                tradeId + 1, tradeId + 2, side.code(), at);
    }

    @Test
    void keepsNewestFirstPerSymbolAndDeduplicatesTradeId() {
        RecentTradeCache cache = new RecentTradeCache();
        cache.add(List.of(
                record(1L, 1, 100, 2, Side.BUY, 1_000L),
                record(2L, 1, 101, 3, Side.SELL, 2_000L),
                record(3L, 2, 50, 1, Side.BUY, 2_500L)));
        // 重放同一批成交不会产生重复记录。
        cache.add(List.of(record(2L, 1, 101, 3, Side.SELL, 2_000L)));

        List<TradeRecord> btc = cache.recent(1, 10);
        assertThat(btc).extracting(TradeRecord::tradeId).containsExactly(2L, 1L);
        assertThat(btc.get(0))
                .isEqualTo(new TradeRecord(2L, 1, 101, 3, 303L, Side.SELL.code(), 2_000L));
        assertThat(cache.recent(2, 10)).extracting(TradeRecord::tradeId).containsExactly(3L);
        assertThat(cache.recent(1, 1)).extracting(TradeRecord::tradeId).containsExactly(2L);
        assertThat(cache.recent(1, 0)).isEmpty();
        assertThat(cache.recent(9, 10)).isEmpty();
        assertThat(cache.latest(1).tradeId()).isEqualTo(2L);
        assertThat(cache.size()).isEqualTo(3);
    }

    @Test
    void trimsToCapacityKeepingNewest() {
        RecentTradeCache cache = new RecentTradeCache();
        List<TradeHistoryRecord> batch = new ArrayList<>();
        for (long id = 1; id <= RecentTradeCache.CAPACITY + 10; id++) {
            batch.add(record(id, 1, 100 + id, 1, Side.BUY, id));
        }
        cache.add(batch);

        List<TradeRecord> trades = cache.recent(1, 1_000);
        assertThat(trades).hasSize(RecentTradeCache.CAPACITY);
        assertThat(trades.get(0).tradeId()).isEqualTo(RecentTradeCache.CAPACITY + 10);
        assertThat(trades.get(trades.size() - 1).tradeId()).isEqualTo(11L);
        // 被淘汰的旧 tradeId 不在缓存中；之后重复出现可正常入队并按容量裁剪。
        cache.add(List.of(record(1L, 1, 101, 1, Side.BUY, 1L)));
        assertThat(cache.recent(1, 1_000).get(0).tradeId())
                .isEqualTo(1L);
    }

    @Test
    void warmUpAppendsOlderTradesBehindLiveOnes() {
        RecentTradeCache cache = new RecentTradeCache();
        cache.add(List.of(record(10L, 1, 110, 1, Side.BUY, 10_000L)));
        cache.warmUp(1, List.of(
                new TradeRecord(9L, 1, 109, 1, 109L, Side.SELL.code(), 9_000L),
                new TradeRecord(10L, 1, 110, 1, 110L, Side.BUY.code(), 10_000L),
                new TradeRecord(8L, 1, 108, 1, 108L, Side.BUY.code(), 8_000L)));

        assertThat(cache.recent(1, 10)).extracting(TradeRecord::tradeId)
                .containsExactly(10L, 9L, 8L);
    }

    @Test
    void ringWrapsManyTimesKeepingNewestAndDeduplicatingWithinCache() {
        RecentTradeCache cache = new RecentTradeCache();
        List<TradeHistoryRecord> batch = new ArrayList<>();
        for (long id = 1; id <= RecentTradeCache.CAPACITY * 3 + 7; id++) {
            batch.add(record(id, 1, 100 + id, 1, Side.BUY, id));
        }
        cache.add(batch);

        List<TradeRecord> newest = cache.recent(1, 1_000);
        assertThat(newest).hasSize(RecentTradeCache.CAPACITY);
        assertThat(newest.get(0).tradeId()).isEqualTo(RecentTradeCache.CAPACITY * 3 + 7);
        assertThat(newest.get(RecentTradeCache.CAPACITY - 1).tradeId())
                .isEqualTo(RecentTradeCache.CAPACITY * 2 + 8L);
        // 仍在缓存内的重复 tradeId 忽略；已被淘汰的 tradeId 可以重新进入队头。
        long newestId = RecentTradeCache.CAPACITY * 3 + 7L;
        cache.add(List.of(record(newestId, 1, 999, 9, Side.SELL, 999L)));
        assertThat(cache.latest(1).tradeId()).isEqualTo(newestId);
        assertThat(cache.latest(1).price()).isEqualTo(100 + newestId);
        cache.add(List.of(record(1L, 1, 123, 1, Side.SELL, 1L)));
        assertThat(cache.latest(1).tradeId()).isEqualTo(1L);
        assertThat(cache.latest(1).price()).isEqualTo(123);
        assertThat(cache.size(1)).isEqualTo(RecentTradeCache.CAPACITY);
    }
}
