package com.exchange.marketdata.kline;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.exchange.common.kline.Kline;
import com.exchange.common.kline.KlineAnchor;
import com.exchange.common.kline.KlineInterval;
import com.exchange.common.kline.KlineRepository;
import com.exchange.common.kline.KlineStoreException;
import com.exchange.common.market.MarketDataTick;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

class KlineServiceImplTest {

    private static final SymbolNames SYMBOLS =
            SymbolNames.fromMap(Map.of(1, "BTCUSDT", 2, "ETHUSDT"));
    private static final KlineInterval M1 = KlineInterval.ONE_MINUTE;
    private static final KlineInterval M5 = KlineInterval.FIVE_MINUTES;

    private static long micros(String iso) {
        return KlineInterval.toMicros(Instant.parse(iso));
    }

    private static MarketDataTick tick(
            int symbolId, long ts, long open, long high, long low, long close,
            long qty, long amount, int trades) {
        return new MarketDataTick(
                symbolId, ts, open, high, low, close, qty, amount, trades);
    }

    private static KlineServiceImpl newService(
            KlineRepository repository, List<KlineInterval> intervals) {
        return new KlineServiceImpl(
                new KlineAggregator(intervals), repository, SYMBOLS, 1_000L);
    }

    @Test
    void notifiesUpdateHandlerWithChangedSnapshotsAfterCommit() {
        InMemoryKlineRepository repository = new InMemoryKlineRepository();
        List<Kline> updates = new ArrayList<>();
        KlineServiceImpl service = new KlineServiceImpl(
                new KlineAggregator(List.of(M1, M5)),
                repository, SYMBOLS, 1_000L, updates::add);

        long t0 = micros("2026-12-21T10:00:10Z");
        service.onTick(0, 100L, tick(1, t0, 100, 102, 99, 101, 10, 1_000, 2));
        // 重复消息（同 slot 且 position 已包含）不再回调。
        service.onTick(0, 100L, tick(1, t0, 100, 102, 99, 101, 10, 1_000, 2));
        service.onTick(0, 101L,
                tick(1, micros("2026-12-21T10:00:40Z"), 101, 103, 100, 102, 5, 510, 1));
        service.onTick(0, 102L,
                tick(1, micros("2026-12-21T10:02:05Z"), 110, 111, 109, 110, 2, 220, 1));

        // 第 1 条：10:00 分钟线开线；第 2 条：同一分钟线更新；
        // 第 3 条：10:00 完成线 + 10:01 平线 + 5m 合并线 + 10:02 新线。
        assertThat(updates).extracting(Kline::interval).contains(
                M1, M5);
        assertThat(updates.get(0).bucketStartMicros()).isEqualTo(micros("2026-12-21T10:00:00Z"));
        assertThat(updates.get(0).closePrice()).isEqualTo(101L);
        assertThat(updates.get(1).closePrice()).isEqualTo(102L);
        assertThat(updates).anyMatch(kline -> kline.interval() == M1
                && kline.bucketStartMicros() == micros("2026-12-21T10:01:00Z")
                && kline.volume() == 0L);
        assertThat(updates).anyMatch(kline -> kline.interval() == M5
                && kline.closePrice() == 102L);
        assertThat(updates.get(updates.size() - 1).bucketStartMicros())
                .isEqualTo(micros("2026-12-21T10:02:00Z"));
    }

    @Test
    void updateHandlerFailureDoesNotBreakTickIngestion() {
        InMemoryKlineRepository repository = new InMemoryKlineRepository();
        KlineServiceImpl service = new KlineServiceImpl(
                new KlineAggregator(List.of(M1)),
                repository, SYMBOLS, 1_000L,
                kline -> {
                    throw new IllegalStateException("push failed");
                });

        service.onTick(0, 100L,
                tick(1, micros("2026-12-21T10:00:10Z"), 100, 102, 99, 101, 10, 1_000, 2));

        assertThat(service.latestKlines(1)).hasSize(1);
        assertThat(service.latestKlines(1).get(0).closePrice()).isEqualTo(101L);
    }

    @Test
    void aggregatesTicksIntoBaseAndHigherIntervalsAndFillsFlats() {
        InMemoryKlineRepository repository = new InMemoryKlineRepository();
        KlineServiceImpl service = newService(repository, List.of(M1, M5));

        long t0 = micros("2026-12-21T10:00:10Z");
        service.onTick(0, 100L, tick(1, t0, 100, 102, 99, 101, 10, 1_000, 2));
        service.onTick(0, 101L,
                tick(1, micros("2026-12-21T10:00:40Z"), 101, 103, 100, 102, 5, 510, 1));

        // 还没有新周期行情：基准线尚未完成，高周期未生成；内存中有当前 1m 线。
        List<Kline> latestBeforeFlush = service.latestKlines(1);
        assertThat(latestBeforeFlush).hasSize(1);
        Kline current = latestBeforeFlush.get(0);
        assertThat(current.interval()).isEqualTo(M1);
        assertThat(current.openPrice()).isEqualTo(100L);
        assertThat(current.highPrice()).isEqualTo(103L);
        assertThat(current.lowPrice()).isEqualTo(99L);
        assertThat(current.closePrice()).isEqualTo(102L);
        assertThat(current.volume()).isEqualTo(15L);
        assertThat(current.amount()).isEqualTo(1_510L);
        assertThat(current.tradeCount()).isEqualTo(3L);
        assertThat(current.sourcePosition()).isEqualTo(101L);
        // 刷新线程启动前，数据只在内存，存储里还没有记录。
        assertThat(repository.findKlines(1, M1, 10)).isEmpty();

        // 10:02 行情：先把完成的 10:00 分钟线合并进 5m，再补 10:01 平线，再开 10:02 新线。
        service.onTick(0, 102L,
                tick(1, micros("2026-12-21T10:02:05Z"), 110, 111, 109, 110, 2, 220, 1));
        service.flushPending();

        List<Kline> minutes = service.klines(1, M1, 10);
        assertThat(minutes).extracting(Kline::bucketStartMicros).containsExactly(
                micros("2026-12-21T10:00:00Z"),
                micros("2026-12-21T10:01:00Z"),
                micros("2026-12-21T10:02:00Z"));
        Kline m10 = minutes.get(0);
        assertThat(m10.openPrice()).isEqualTo(100L);
        assertThat(m10.highPrice()).isEqualTo(103L);
        assertThat(m10.lowPrice()).isEqualTo(99L);
        assertThat(m10.closePrice()).isEqualTo(102L);
        assertThat(m10.volume()).isEqualTo(15L);
        assertThat(m10.amount()).isEqualTo(1_510L);
        assertThat(m10.tradeCount()).isEqualTo(3L);
        assertThat(m10.sourcePosition()).isEqualTo(101L);

        Kline flat = minutes.get(1);
        assertThat(flat.openPrice()).isEqualTo(102L);
        assertThat(flat.highPrice()).isEqualTo(102L);
        assertThat(flat.lowPrice()).isEqualTo(102L);
        assertThat(flat.closePrice()).isEqualTo(102L);
        assertThat(flat.volume()).isZero();
        assertThat(flat.amount()).isZero();
        assertThat(flat.tradeCount()).isZero();
        assertThat(flat.sourcePosition()).isEqualTo(102L);

        Kline m2 = minutes.get(2);
        assertThat(m2.openPrice()).isEqualTo(102L);
        assertThat(m2.highPrice()).isEqualTo(111L);
        assertThat(m2.lowPrice()).isEqualTo(102L);
        assertThat(m2.closePrice()).isEqualTo(110L);
        assertThat(m2.volume()).isEqualTo(2L);
        assertThat(m2.amount()).isEqualTo(220L);
        assertThat(m2.tradeCount()).isEqualTo(1L);

        List<Kline> fiveMinutes = service.klines(1, M5, 10);
        assertThat(fiveMinutes).hasSize(1);
        Kline bar5 = fiveMinutes.get(0);
        assertThat(bar5.bucketStartMicros()).isEqualTo(micros("2026-12-21T10:00:00Z"));
        assertThat(bar5.openPrice()).isEqualTo(100L);
        assertThat(bar5.highPrice()).isEqualTo(103L);
        assertThat(bar5.lowPrice()).isEqualTo(99L);
        assertThat(bar5.closePrice()).isEqualTo(102L);
        assertThat(bar5.volume()).isEqualTo(15L);
        assertThat(bar5.amount()).isEqualTo(1_510L);
        assertThat(bar5.tradeCount()).isEqualTo(3L);
        assertThat(bar5.sourcePosition()).isEqualTo(101L);

        assertThat(repository.findAnchor(1, M1).bucketStartMicros())
                .isEqualTo(micros("2026-12-21T10:02:00Z"));
        assertThat(repository.findAnchor(1, M5).bucketStartMicros())
                .isEqualTo(micros("2026-12-21T10:00:00Z"));

        List<Kline> latest = service.latestKlines(1);
        assertThat(latest).extracting(Kline::interval).containsExactly(M1, M5);
        assertThat(latest.get(1)).isEqualTo(bar5);

        // 10:11 行情：10:02 分钟线合并进 5m(10:00)，基准线补 10:03~10:10 平线；
        // 10:12 行情：10:11 分钟线进入 5m(10:10)，5m 补 10:05 平线并以 10:00 的 close 续线。
        service.onTick(0, 103L,
                tick(1, micros("2026-12-21T10:11:05Z"), 110, 112, 108, 111, 3, 333, 1));
        service.onTick(0, 104L,
                tick(1, micros("2026-12-21T10:12:05Z"), 111, 113, 110, 112, 4, 448, 1));
        service.flushPending();

        List<Kline> minutesAfter = service.klines(1, M1, 100);
        assertThat(minutesAfter).hasSize(13);
        Kline m1003 = minutesAfter.get(3);
        assertThat(m1003.bucketStartMicros()).isEqualTo(micros("2026-12-21T10:03:00Z"));
        assertThat(m1003.closePrice()).isEqualTo(110L);
        assertThat(m1003.volume()).isZero();
        Kline m1011 = minutesAfter.get(11);
        assertThat(m1011.bucketStartMicros()).isEqualTo(micros("2026-12-21T10:11:00Z"));
        assertThat(m1011.openPrice()).isEqualTo(110L);
        assertThat(m1011.highPrice()).isEqualTo(112L);
        assertThat(m1011.lowPrice()).isEqualTo(108L);
        assertThat(m1011.closePrice()).isEqualTo(111L);
        assertThat(m1011.volume()).isEqualTo(3L);
        Kline m1012 = minutesAfter.get(12);
        assertThat(m1012.bucketStartMicros()).isEqualTo(micros("2026-12-21T10:12:00Z"));
        assertThat(m1012.openPrice()).isEqualTo(111L);
        assertThat(m1012.highPrice()).isEqualTo(113L);
        assertThat(m1012.lowPrice()).isEqualTo(110L);
        assertThat(m1012.closePrice()).isEqualTo(112L);
        assertThat(m1012.volume()).isEqualTo(4L);

        List<Kline> fiveMinutesAfter = service.klines(1, M5, 10);
        assertThat(fiveMinutesAfter).extracting(Kline::bucketStartMicros).containsExactly(
                micros("2026-12-21T10:00:00Z"),
                micros("2026-12-21T10:05:00Z"),
                micros("2026-12-21T10:10:00Z"));
        Kline bar50 = fiveMinutesAfter.get(0);
        assertThat(bar50.openPrice()).isEqualTo(100L);
        assertThat(bar50.highPrice()).isEqualTo(111L);
        assertThat(bar50.lowPrice()).isEqualTo(99L);
        assertThat(bar50.closePrice()).isEqualTo(110L);
        assertThat(bar50.volume()).isEqualTo(17L);
        assertThat(bar50.amount()).isEqualTo(1_730L);
        assertThat(bar50.tradeCount()).isEqualTo(4L);
        Kline bar55 = fiveMinutesAfter.get(1);
        assertThat(bar55.openPrice()).isEqualTo(110L);
        assertThat(bar55.closePrice()).isEqualTo(110L);
        assertThat(bar55.volume()).isZero();
        Kline bar510 = fiveMinutesAfter.get(2);
        assertThat(bar510.openPrice()).isEqualTo(110L);
        assertThat(bar510.highPrice()).isEqualTo(112L);
        assertThat(bar510.lowPrice()).isEqualTo(108L);
        assertThat(bar510.closePrice()).isEqualTo(111L);
        assertThat(bar510.volume()).isEqualTo(3L);
        assertThat(bar510.amount()).isEqualTo(333L);
        assertThat(bar510.tradeCount()).isEqualTo(1L);
    }

    @Test
    void ignoresDuplicateAndLateTicks() {
        InMemoryKlineRepository repository = new InMemoryKlineRepository();
        KlineServiceImpl service = newService(repository, List.of(M1, M5));
        long t0 = micros("2026-12-21T10:00:10Z");
        MarketDataTick first = tick(1, t0, 100, 102, 99, 101, 10, 1_000, 2);

        service.onTick(0, 5L, first);
        service.onTick(0, 5L, first);
        assertThat(service.statusJson()).contains("\"duplicateTicks\":1");
        assertThat(service.latestKlines(1).get(0).volume()).isEqualTo(10L);

        service.onTick(0, 6L, tick(1, t0 + 1, 101, 103, 100, 102, 5, 510, 1));
        Kline current = service.latestKlines(1).get(0);
        assertThat(current.volume()).isEqualTo(15L);
        assertThat(current.amount()).isEqualTo(1_510L);
        assertThat(current.tradeCount()).isEqualTo(3L);

        // 进入下一周期后再收到更早 bucket 的行情：迟到，忽略。
        service.onTick(0, 7L,
                tick(1, micros("2026-12-21T10:02:05Z"), 110, 111, 109, 110, 2, 220, 1));
        service.onTick(0, 8L,
                tick(1, micros("2026-12-21T10:00:20Z"), 50, 50, 50, 50, 99, 4_950, 1));
        assertThat(service.statusJson()).contains("\"lateTicks\":1");
        Kline latestMinute = service.latestKlines(1).get(0);
        assertThat(latestMinute.bucketStartMicros())
                .isEqualTo(micros("2026-12-21T10:02:00Z"));
        assertThat(latestMinute.openPrice()).isEqualTo(102L);
        assertThat(latestMinute.volume()).isEqualTo(2L);
    }

    @Test
    void resumesFromStoredAnchorAfterRestartAndSkipsLateReplay() {
        InMemoryKlineRepository repository = new InMemoryKlineRepository();
        KlineServiceImpl first = newService(repository, List.of(M1, M5));
        first.onTick(0, 100L,
                tick(1, micros("2026-12-21T10:00:10Z"), 100, 102, 99, 101, 10, 1_000, 2));
        first.onTick(0, 101L,
                tick(1, micros("2026-12-21T10:01:10Z"), 101, 105, 100, 104, 5, 505, 1));
        first.flushPending();

        // 模拟进程重启：新聚合器 / 新 service，复用同一份存储。
        KlineServiceImpl second = newService(repository, List.of(M1, M5));
        second.onTick(0, 102L,
                tick(1, micros("2026-12-21T10:02:10Z"), 104, 106, 103, 105, 2, 210, 1));
        second.flushPending();

        List<Kline> minutes = second.klines(1, M1, 10);
        assertThat(minutes).extracting(Kline::bucketStartMicros).containsExactly(
                micros("2026-12-21T10:00:00Z"),
                micros("2026-12-21T10:01:00Z"),
                micros("2026-12-21T10:02:00Z"));
        Kline m1001 = minutes.get(1);
        assertThat(m1001.openPrice()).isEqualTo(101L);
        assertThat(m1001.highPrice()).isEqualTo(105L);
        assertThat(m1001.lowPrice()).isEqualTo(100L);
        assertThat(m1001.closePrice()).isEqualTo(104L);
        Kline m1002 = minutes.get(2);
        assertThat(m1002.openPrice()).isEqualTo(104L);
        assertThat(m1002.highPrice()).isEqualTo(106L);
        assertThat(m1002.lowPrice()).isEqualTo(103L);
        assertThat(m1002.closePrice()).isEqualTo(105L);
        assertThat(m1002.volume()).isEqualTo(2L);

        // 重启后 10:01 分钟线被合并进已有的 5m(10:00)，水位衔接不重复累计。
        List<Kline> fiveMinutes = second.klines(1, M5, 10);
        assertThat(fiveMinutes).hasSize(1);
        Kline bar5 = fiveMinutes.get(0);
        assertThat(bar5.openPrice()).isEqualTo(100L);
        assertThat(bar5.highPrice()).isEqualTo(105L);
        assertThat(bar5.lowPrice()).isEqualTo(99L);
        assertThat(bar5.closePrice()).isEqualTo(104L);
        assertThat(bar5.volume()).isEqualTo(15L);
        assertThat(bar5.amount()).isEqualTo(1_505L);
        assertThat(bar5.tradeCount()).isEqualTo(3L);
        assertThat(bar5.sourcePosition()).isEqualTo(101L);

        // 第三次启动重放旧行情（早于锚点 bucket）：按迟到忽略，不改写已有数据。
        KlineServiceImpl third = newService(repository, List.of(M1, M5));
        third.onTick(0, 101L,
                tick(1, micros("2026-12-21T10:01:10Z"), 101, 105, 100, 104, 5, 505, 1));
        third.flushPending();
        assertThat(third.klines(1, M1, 10)).isEqualTo(minutes);
        assertThat(third.klines(1, M5, 10)).isEqualTo(fiveMinutes);
    }

    @Test
    void clearKlinesRemovesStoredAndInMemoryState() {
        InMemoryKlineRepository repository = new InMemoryKlineRepository();
        KlineServiceImpl service = newService(repository, List.of(M1, M5));
        service.onTick(0, 1L,
                tick(1, micros("2026-12-21T10:00:10Z"), 100, 102, 99, 101, 10, 1_000, 2));
        service.flushPending();
        assertThat(service.klines(1, M1, 10)).hasSize(1);

        long deleted = service.clearKlines();
        assertThat(deleted).isEqualTo(1L);
        assertThat(service.klines(1, M1, 10)).isEmpty();
        assertThat(service.latestKlines(1)).isEmpty();
        assertThat(repository.findAnchor(1, M1)).isNull();
        // 清空后刷新线程不会把旧快照写回。
        service.flushPending();
        assertThat(repository.findKlines(1, M1, 10)).isEmpty();

        // 清空后重新从行情开始：没有上一根时以行情 open 开盘。
        service.onTick(0, 2L,
                tick(1, micros("2026-12-21T10:05:10Z"), 120, 122, 119, 121, 1, 121, 1));
        service.flushPending();
        List<Kline> reopened = service.klines(1, M1, 10);
        assertThat(reopened).hasSize(1);
        assertThat(reopened.get(0).openPrice()).isEqualTo(120L);
    }

    @Test
    void keepsPendingSnapshotsForRetryWhenStoreFails() {
        FlakyRepository repository = new FlakyRepository();
        KlineServiceImpl service = newService(repository, List.of(M1, M5));
        service.onTick(0, 1L,
                tick(1, micros("2026-12-21T10:00:10Z"), 100, 102, 99, 101, 10, 1_000, 2));

        repository.failInserts = true;
        assertThatThrownBy(service::flushPending)
                .isInstanceOf(KlineStoreException.class);
        assertThat(repository.upsertCalls).isZero();
        assertThat(service.statusJson()).contains("\"pendingKlines\":1");

        repository.failInserts = false;
        service.flushPending();
        assertThat(service.statusJson()).contains("\"pendingKlines\":0");
        assertThat(repository.upsertCalls).isEqualTo(1);
        assertThat(repository.findKlines(1, M1, 10)).hasSize(1);
        assertThat(repository.findAnchor(1, M1)).isNotNull();
        assertThat(service.statusJson()).contains("\"flushErrors\":0");
        assertThat(service.statusJson()).contains("\"flushedKlines\":1");
    }

    @Test
    void retriesAnchorWriteWithoutDuplicatingKlineWrite() {
        FlakyRepository repository = new FlakyRepository();
        KlineServiceImpl service = newService(repository, List.of(M1));
        service.onTick(0, 1L,
                tick(1, micros("2026-12-21T10:00:10Z"), 100, 102, 99, 101, 10, 1_000, 2));

        repository.failAnchors = true;
        assertThatThrownBy(service::flushPending)
                .isInstanceOf(KlineStoreException.class);
        assertThat(repository.findAnchor(1, M1)).isNull();
        assertThat(service.statusJson()).contains("\"pendingKlines\":0");

        repository.failAnchors = false;
        service.flushPending();
        assertThat(repository.findAnchor(1, M1)).isNotNull();
        assertThat(repository.upsertCalls).isEqualTo(2);
        assertThat(service.statusJson()).contains("\"flushedKlines\":1");
    }

    @Test
    void closeFlushesPendingSnapshots() {
        InMemoryKlineRepository repository = new InMemoryKlineRepository();
        KlineServiceImpl service = newService(repository, List.of(M1));
        service.onTick(0, 1L,
                tick(1, micros("2026-12-21T10:00:10Z"), 100, 102, 99, 101, 10, 1_000, 2));
        assertThat(repository.findKlines(1, M1, 10)).isEmpty();

        service.close();
        assertThat(repository.findKlines(1, M1, 10)).hasSize(1);
    }

    private static final class FlakyRepository implements KlineRepository {

        private final InMemoryKlineRepository delegate = new InMemoryKlineRepository();
        private boolean failInserts;
        private boolean failAnchors;
        private int upsertCalls;

        @Override
        public KlineAnchor findAnchor(int symbolId, KlineInterval interval) {
            return delegate.findAnchor(symbolId, interval);
        }

        @Override
        public Kline findLatestKline(int symbolId, KlineInterval interval) {
            return delegate.findLatestKline(symbolId, interval);
        }

        @Override
        public List<Kline> findKlinesBetween(
                int symbolId, KlineInterval interval, long fromMicros, long toMicros) {
            return delegate.findKlinesBetween(symbolId, interval, fromMicros, toMicros);
        }

        @Override
        public List<Kline> findKlines(int symbolId, KlineInterval interval, int limit) {
            return delegate.findKlines(symbolId, interval, limit);
        }

        @Override
        public List<Kline> findRecentKlines(
                Integer symbolId, KlineInterval interval, int limit) {
            return delegate.findRecentKlines(symbolId, interval, limit);
        }

        @Override
        public void insertKlines(List<Kline> klines) {
            if (failInserts) {
                throw new KlineStoreException("insert failed");
            }
            delegate.insertKlines(klines);
        }

        @Override
        public void upsertAnchors(List<KlineAnchor> anchors) {
            upsertCalls++;
            if (failAnchors) {
                throw new KlineStoreException("anchor failed");
            }
            delegate.upsertAnchors(anchors);
        }

        @Override
        public long truncateKlines() {
            return delegate.truncateKlines();
        }
    }
}
