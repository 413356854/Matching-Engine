package com.exchange.marketdata.trade;

import com.exchange.common.history.TradeHistoryRecord;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;

/**
 * 每个交易对的最新成交内存队列（容量 {@value #CAPACITY}，最新在前）。
 *
 * <p>移植自 Matching Engine 行情模块的 {@code RecentTradeCache}，输入改为本项目 Order 成交
 * 历史流的 {@link TradeHistoryRecord}（{@code order-slot-N-trade-aeron}，与 history 服务
 * 共用同一份成交数据）。</p>
 *
 * <p><b>写入</b>：消费线程把批次内的成交按顺序推入对应交易对队列（头部最新、尾部最旧），
 * 重复的 {@code tradeId} 直接忽略，保证重放 / 重复消费不产生重复记录。同一交易对的读写由
 * 该交易对的监视器锁串行。</p>
 *
 * <p><b>启动预热</b>：可由调用方从 {@code mf_trade} 查出最新 {@value #CAPACITY} 条成交后调用
 * {@link #warmUp(int, List)}（最新在前）。预热记录追加到队尾，与预热期间到达的实时成交并存，
 * 按 {@code tradeId} 去重。</p>
 *
 * <p><b>读取</b>：最新成交列表接口与盘口 WebSocket 推送都只读这份缓存，不查 QuestDB；
 * {@code limit} 超过容量按容量截断。</p>
 */
public final class RecentTradeCache {

    /** 每个交易对保留的成交条数；接口与 WebSocket 推送共用该上限。 */
    public static final int CAPACITY = 50;

    private final ConcurrentMap<Integer, SymbolTrades> bySymbol = new ConcurrentHashMap<>();

    /**
     * 把一批成交放入对应交易对队列（最新在前）并裁剪到容量上限。
     *
     * @param records 本批成交历史记录，按撮合产生顺序（旧 → 新）
     */
    public void add(List<TradeHistoryRecord> records) {
        if (records == null || records.isEmpty()) {
            return;
        }
        Map<Integer, List<TradeRecord>> grouped = new LinkedHashMap<>();
        for (TradeHistoryRecord record : records) {
            if (record == null || record.symbolId() <= 0) {
                continue;
            }
            grouped.computeIfAbsent(record.symbolId(), ignored -> new ArrayList<>())
                    .add(new TradeRecord(
                            record.tradeId(),
                            record.symbolId(),
                            record.price(),
                            record.quantity(),
                            record.amount(),
                            record.takerSide(),
                            record.executedAtMicros()));
        }
        grouped.forEach((symbolId, trades) -> cache(symbolId).add(trades));
    }

    /**
     * 预热：把从存储读出的历史成交（最新在前）追加到该交易对队尾。
     *
     * <p>实时消费线程可能已经写入了更新的成交（在队头）；预热数据放在它们之后，
     * 已存在的 {@code tradeId} 跳过。</p>
     */
    public void warmUp(int symbolId, List<TradeRecord> newestFirst) {
        if (symbolId <= 0 || newestFirst == null || newestFirst.isEmpty()) {
            return;
        }
        cache(symbolId).addOlder(newestFirst);
    }

    /**
     * 查询某交易对缓存的成交，最新在前；{@code limit} 超过容量按容量截断。
     */
    public List<TradeRecord> recent(int symbolId, int limit) {
        SymbolTrades cache = bySymbol.get(symbolId);
        return cache == null ? List.of() : cache.snapshot(limit);
    }

    /** 最近一笔成交记录；没有成交时返回 {@code null}。 */
    public TradeRecord latest(int symbolId) {
        SymbolTrades cache = bySymbol.get(symbolId);
        return cache == null ? null : cache.peekNewest();
    }

    /** 已缓存成交记录总数（观测 / 测试用）。 */
    public int size() {
        int total = 0;
        for (SymbolTrades cache : bySymbol.values()) {
            total += cache.size();
        }
        return total;
    }

    /** 观测 / 测试用：某交易对当前缓存条数。 */
    public int size(int symbolId) {
        SymbolTrades cache = bySymbol.get(symbolId);
        return cache == null ? 0 : cache.size();
    }

    private SymbolTrades cache(int symbolId) {
        return bySymbol.computeIfAbsent(symbolId, ignored -> new SymbolTrades());
    }

    /**
     * 单个交易对的成交队列；所有读写都在实例锁内。
     *
     * <p>{@code trades} 头部最新、尾部最旧；{@code tradeIds} 与队列同步维护，用于去重。</p>
     */
    private static final class SymbolTrades {

        private final ArrayDeque<TradeRecord> trades = new ArrayDeque<>(CAPACITY);
        private final Set<Long> tradeIds = new HashSet<>();

        /** 按成交顺序（旧 → 新）放入队头；重复的 tradeId 直接忽略。 */
        synchronized void add(List<TradeRecord> records) {
            for (TradeRecord trade : records) {
                if (tradeIds.add(trade.tradeId())) {
                    trades.addFirst(trade);
                }
            }
            trim();
        }

        /** 历史预热数据（最新在前）追加到队尾；重复的 tradeId 直接忽略。 */
        synchronized void addOlder(List<TradeRecord> newestFirst) {
            for (TradeRecord trade : newestFirst) {
                if (tradeIds.add(trade.tradeId())) {
                    trades.addLast(trade);
                }
            }
            trim();
        }

        synchronized TradeRecord peekNewest() {
            return trades.peekFirst();
        }

        synchronized List<TradeRecord> snapshot(int limit) {
            int size = Math.min(Math.max(limit, 0), Math.min(trades.size(), CAPACITY));
            if (size == 0) {
                return List.of();
            }
            List<TradeRecord> result = new ArrayList<>(size);
            Iterator<TradeRecord> iterator = trades.iterator();
            while (iterator.hasNext() && result.size() < size) {
                result.add(iterator.next());
            }
            return List.copyOf(result);
        }

        synchronized int size() {
            return trades.size();
        }

        private void trim() {
            while (trades.size() > CAPACITY) {
                TradeRecord removed = trades.removeLast();
                tradeIds.remove(removed.tradeId());
            }
        }
    }
}
