package com.exchange.marketdata.trade;

import com.exchange.common.history.TradeHistoryRecord;
import java.util.List;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.atomic.AtomicReferenceArray;

/**
 * 每个交易对的最新成交内存队列（容量 {@value #CAPACITY}，最新在前）。
 *
 * <p>移植自 Matching Engine 行情模块的 {@code RecentTradeCache}，输入改为本项目 Order 成交
 * 历史流的 {@link TradeHistoryRecord}（{@code order-slot-N-trade-aeron}，与 history 服务
 * 共用同一份成交数据）。</p>
 *
 * <p><b>写入</b>：消费线程把批次内的成交按顺序推入对应交易对队列（头部最新、尾部最旧），
 * 重复的 {@code tradeId} 直接忽略，保证重放 / 重复消费不产生重复记录。写入路径只把原始字段
 * 写入每个交易对固定容量的原始类型环形缓冲（不分配 {@link TradeRecord}、不装箱、不建临时
 * 分组容器），读取时再按需组装对象。同一交易对的读写由该交易对的监视器锁串行。</p>
 *
 * <p><b>启动预热</b>：可由调用方从 {@code mf_trade} 查出最新 {@value #CAPACITY} 条成交后调用
 * {@link #warmUp(int, List)}（最新在前）。预热记录追加到队尾，与预热期间到达的实时成交并存，
 * 按 {@code tradeId} 去重。</p>
 *
 * <p><b>读取</b>：最新成交列表接口与盘口 WebSocket 推送都只读这份缓存，不查 QuestDB；
 * {@code limit} 超过容量按容量截断。读路径频率远低于写入，按调用按需构造 {@link TradeRecord}。</p>
 */
public final class RecentTradeCache {

    /** 每个交易对保留的成交条数；接口与 WebSocket 推送共用该上限。 */
    public static final int CAPACITY = 50;

    /** 小 symbolId 直接数组索引上限；超范围仍回退 CHM，兼容任意正整数 symbolId。 */
    private static final int DENSE_SYMBOL_LIMIT = 1_024;

    private final ConcurrentMap<Integer, SymbolTrades> bySymbol = new ConcurrentHashMap<>();
    private final AtomicReferenceArray<SymbolTrades> denseBySymbol =
            new AtomicReferenceArray<>(DENSE_SYMBOL_LIMIT);

    /**
     * 把一批成交放入对应交易对队列（最新在前）并裁剪到容量上限。
     *
     * @param records 本批成交历史记录，按撮合产生顺序（旧 → 新）
     */
    public void add(List<TradeHistoryRecord> records) {
        if (records == null || records.isEmpty()) {
            return;
        }
        // 同一批次内相邻成交经常属于同一交易对，缓存上一个 SymbolTrades 减少 Map 查找。
        int lastSymbolId = 0;
        SymbolTrades lastTrades = null;
        for (int i = 0, size = records.size(); i < size; i++) {
            TradeHistoryRecord record = records.get(i);
            if (record == null || record.symbolId() <= 0) {
                continue;
            }
            int symbolId = record.symbolId();
            SymbolTrades trades;
            if (symbolId == lastSymbolId) {
                trades = lastTrades;
            } else {
                trades = cache(symbolId);
                lastSymbolId = symbolId;
                lastTrades = trades;
            }
            trades.addLive(
                    record.tradeId(),
                    record.price(),
                    record.quantity(),
                    record.amount(),
                    record.takerSide(),
                    record.executedAtMicros());
        }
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
        SymbolTrades cache = lookup(symbolId);
        return cache == null ? List.of() : cache.snapshot(limit);
    }

    /** 最近一笔成交记录；没有成交时返回 {@code null}。 */
    public TradeRecord latest(int symbolId) {
        SymbolTrades cache = lookup(symbolId);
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
        SymbolTrades cache = lookup(symbolId);
        return cache == null ? 0 : cache.size();
    }

    private SymbolTrades lookup(int symbolId) {
        if (symbolId > 0 && symbolId < DENSE_SYMBOL_LIMIT) {
            return denseBySymbol.get(symbolId);
        }
        return bySymbol.get(symbolId);
    }

    private SymbolTrades cache(int symbolId) {
        if (symbolId > 0 && symbolId < DENSE_SYMBOL_LIMIT) {
            SymbolTrades existing = denseBySymbol.get(symbolId);
            if (existing != null) {
                return existing;
            }
            // 每个 symbol 仅首次创建走 CHM（同时保留在 bySymbol 供 size() 遍历）；热路径只读数组。
            SymbolTrades created = bySymbol.computeIfAbsent(
                    symbolId, key -> new SymbolTrades(key));
            denseBySymbol.compareAndSet(symbolId, null, created);
            return created;
        }
        return bySymbol.computeIfAbsent(symbolId, key -> new SymbolTrades(key));
    }

    /**
     * 单个交易对的成交环形缓冲；所有读写都在实例锁内。
     *
     * <p>{@code head} 指向最新一笔成交所在槽位；从 head 向前（下标递减、回绕）依次变旧。
     * 队列满时 {@code addLive} 直接覆盖最旧槽位；去重使用每 symbol 固定 128 槽原始 long
     * 开放寻址表（backward-shift 删除），O(1) 判断 tradeId 是否仍在窗口内，不装箱、不分配节点。</p>
     */
    private static final class SymbolTrades {

        /** 去重表容量：128 槽承载最多 50 条活跃成交，负载 <40%。 */
        private static final int DEDUP_TABLE_SIZE = 128;
        private static final int DEDUP_TABLE_MASK = DEDUP_TABLE_SIZE - 1;

        private final int symbolId;
        private final long[] tradeIds = new long[CAPACITY];
        private final long[] prices = new long[CAPACITY];
        private final long[] quantities = new long[CAPACITY];
        private final long[] amounts = new long[CAPACITY];
        private final byte[] takerSides = new byte[CAPACITY];
        private final long[] executedAtMicros = new long[CAPACITY];
        /** tradeId 开放寻址去重表；used=1 表示该槽位占用，删除时做 backward-shift。 */
        private final long[] dedupKeys = new long[DEDUP_TABLE_SIZE];
        private final byte[] dedupUsed = new byte[DEDUP_TABLE_SIZE];
        /** 去重表槽位 -> 环形缓冲槽位（0..CAPACITY-1），backward-shift 时同步移动。 */
        private final int[] dedupRingSlots = new int[DEDUP_TABLE_SIZE];
        /** 环形缓冲槽位 -> 该成交在去重表中的槽位，淘汰最旧成交时 O(1) 定位删除。 */
        private final int[] ringDedupIndex = new int[CAPACITY];
        /**
         * 已写入过的最大 tradeId（只增不减）。正常撮合 tradeId 单调递增，新 tradeId 大于该值
         * 时必不在当前 50 条窗口内，可跳过 containsTradeId 探测直接写入。
         */
        private long maxTradeId = Long.MIN_VALUE;
        /** 最新成交槽位下标；初始为 0，首次写入推进到 1。 */
        private int head;
        private int size;

        SymbolTrades(int symbolId) {
            this.symbolId = symbolId;
        }

        /** 按成交顺序（旧 → 新）放入队头；重复的 tradeId 直接忽略。 */
        synchronized void addLive(
                long tradeId,
                long price,
                long quantity,
                long amount,
                byte takerSide,
                long executedAt) {
            boolean definitelyNew = tradeId > maxTradeId;
            if (!definitelyNew && containsTradeId(tradeId)) {
                return;
            }
            int nextHead = head + 1;
            if (nextHead == CAPACITY) {
                nextHead = 0;
            }
            head = nextHead;
            if (size < CAPACITY) {
                size++;
            } else {
                // 容量已满时 nextHead 恰好是被覆盖的最旧槽位；通过预存槽位 O(1) 定位并删除。
                eraseDedupSlot(ringDedupIndex[nextHead]);
            }
            int dedupIndex = insertDedupTradeId(tradeId, nextHead);
            ringDedupIndex[nextHead] = dedupIndex;
            if (tradeId > maxTradeId) {
                maxTradeId = tradeId;
            }
            writeSlot(nextHead, tradeId, price, quantity, amount, takerSide, executedAt);
        }

        /** 历史预热数据（最新在前）追加到队尾；重复的 tradeId 直接忽略。 */
        synchronized void addOlder(List<TradeRecord> newestFirst) {
            for (int i = 0, count = newestFirst.size(); i < count; i++) {
                TradeRecord trade = newestFirst.get(i);
                if (trade == null || containsTradeId(trade.tradeId())) {
                    continue;
                }
                if (size >= CAPACITY) {
                    // 预热数据比当前所有成交都旧，队列已满时追加后会被裁剪掉，直接跳过。
                    continue;
                }
                int tail = head - size;
                if (tail < 0) {
                    tail += CAPACITY;
                }
                int dedupIndex = insertDedupTradeId(trade.tradeId(), tail);
                ringDedupIndex[tail] = dedupIndex;
                if (trade.tradeId() > maxTradeId) {
                    maxTradeId = trade.tradeId();
                }
                writeSlot(
                        tail,
                        trade.tradeId(),
                        trade.price(),
                        trade.quantity(),
                        trade.amount(),
                        trade.takerSide(),
                        trade.executedAtMicros());
                size++;
            }
        }

        synchronized TradeRecord peekNewest() {
            return size == 0 ? null : toRecord(head);
        }

        synchronized List<TradeRecord> snapshot(int limit) {
            int count = Math.min(Math.max(limit, 0), size);
            if (count == 0) {
                return List.of();
            }
            TradeRecord[] result = new TradeRecord[count];
            int index = head;
            for (int i = 0; i < count; i++) {
                result[i] = toRecord(index);
                index = index == 0 ? CAPACITY - 1 : index - 1;
            }
            return List.of(result);
        }

        synchronized int size() {
            return size;
        }

        private boolean containsTradeId(long tradeId) {
            int index = hashTradeId(tradeId) & DEDUP_TABLE_MASK;
            while (dedupUsed[index] != 0) {
                if (dedupKeys[index] == tradeId) {
                    return true;
                }
                index = (index + 1) & DEDUP_TABLE_MASK;
            }
            return false;
        }

        /** 调用方已确认 tradeId 不在去重表中；返回写入槽位。 */
        private int insertDedupTradeId(long tradeId, int ringSlot) {
            int index = hashTradeId(tradeId) & DEDUP_TABLE_MASK;
            while (dedupUsed[index] != 0) {
                index = (index + 1) & DEDUP_TABLE_MASK;
            }
            dedupKeys[index] = tradeId;
            dedupUsed[index] = 1;
            dedupRingSlots[index] = ringSlot;
            return index;
        }

        /**
         * 已知槽位删除并做 backward-shift；移动表项时同步更新对应环形槽位的去重表下标，
         * 使后续淘汰仍可直接定位，不需要按 tradeId 重新探测。
         */
        private void eraseDedupSlot(int hole) {
            int next = (hole + 1) & DEDUP_TABLE_MASK;
            while (dedupUsed[next] != 0) {
                int ideal = hashTradeId(dedupKeys[next]) & DEDUP_TABLE_MASK;
                if (((hole - ideal) & DEDUP_TABLE_MASK)
                        < ((next - ideal) & DEDUP_TABLE_MASK)) {
                    dedupKeys[hole] = dedupKeys[next];
                    dedupUsed[hole] = 1;
                    int movedRingSlot = dedupRingSlots[next];
                    dedupRingSlots[hole] = movedRingSlot;
                    ringDedupIndex[movedRingSlot] = hole;
                    hole = next;
                }
                next = (next + 1) & DEDUP_TABLE_MASK;
            }
            dedupUsed[hole] = 0;
            dedupRingSlots[hole] = -1;
        }

        private static int hashTradeId(long tradeId) {
            long h = tradeId * 0x9E3779B97F4A7C15L;
            return (int) (h ^ (h >>> 32));
        }

        private void writeSlot(
                int index,
                long tradeId,
                long price,
                long quantity,
                long amount,
                byte takerSide,
                long executedAt) {
            tradeIds[index] = tradeId;
            prices[index] = price;
            quantities[index] = quantity;
            amounts[index] = amount;
            takerSides[index] = takerSide;
            executedAtMicros[index] = executedAt;
        }

        private TradeRecord toRecord(int index) {
            return new TradeRecord(
                    tradeIds[index],
                    symbolId,
                    prices[index],
                    quantities[index],
                    amounts[index],
                    takerSides[index],
                    executedAtMicros[index]);
        }
    }
}
