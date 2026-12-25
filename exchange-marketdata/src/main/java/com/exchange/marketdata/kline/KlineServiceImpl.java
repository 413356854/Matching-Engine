package com.exchange.marketdata.kline;

import com.exchange.common.kline.Kline;
import com.exchange.common.kline.KlineAnchor;
import com.exchange.common.kline.KlineInterval;
import com.exchange.common.kline.KlineRepository;
import com.exchange.common.market.MarketDataTick;
import java.lang.System.Logger;
import java.lang.System.Logger.Level;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

/**
 * 行情 K 线聚合实现（移植自 Matching Engine 行情模块的 {@code MarketDataServiceImpl}）。
 *
 * <p><b>定时刷新</b>：消费线程收到行情时只更新 {@link KlineAggregator} 里的当前 K 线，把
 * 最新快照放进 {@link #pendingKlines}；独立的后台线程每
 * {@code marketdata.kline.flush-interval-ms}（默认 1000ms）把有变化的 bucket 的完整快照
 * 批量写入 QuestDB，写成功后推进锚点。消费路径不等待数据库 ack；进程崩溃最多丢失一个刷新
 * 间隔内的增量。</p>
 *
 * <p><b>两级聚合</b>：逐条行情只更新基准周期（通常为 1m）；基准线完成后（下一周期的行情
 * 到达时）再把它合并到配置的更高周期（5m/15m/30m/1h/4h/12h/1d/1M）。高周期因此最多滞后
 * 当前基准线一根，但消费线程的逐条工作量从 N 个周期降到 1 个周期。</p>
 *
 * <p><b>锚点与补线</b>：每个 {@code (symbol, interval)} 锚点记录已经计算到的最新 bucket。
 * 开始计算前先确认当前位置（内存未命中时才读库）：</p>
 * <ul>
 *   <li>没有锚点：说明是新线，以当前行情新建 K 线；</li>
 *   <li>锚点早于行情 bucket：中间没有成交的 bucket 补成平线（OHLC 沿用上一根收盘价，量为 0），
 *       再把锚点推进到行情 bucket；</li>
 *   <li>锚点等于行情 bucket：取出已有 K 线更新。</li>
 * </ul>
 * 锚点晚于行情 bucket 的迟到行情不参与 K 线计算。刷新线程只在 K 线写成功后才推进锚点，
 * 因此锚点永远不会领先于已落库的快照。
 *
 * <p><b>幂等与重启</b>：K 线快照带 {@code (source_slot, source_position)} 水位，重投时
 * 已包含的记录直接跳过。写库失败时待写数据保留在内存，下一个刷新间隔重试；进程重启后按
 * 锚点 / 库里最新快照恢复聚合位置。QuestDB 暂时不可用时恢复失败会降级为纯内存聚合，
 * 不阻塞行情消费，恢复后由刷新线程补写。</p>
 */
public final class KlineServiceImpl implements KlineService {

    private static final Logger LOG = System.getLogger(KlineServiceImpl.class.getName());
    private static final String FLUSH_THREAD_NAME = "marketdata-kline-flush";

    private final KlineAggregator aggregator;
    private final KlineRepository repository;
    private final SymbolNames symbols;
    private final long flushIntervalMs;
    /** 内存 K 线变化后的实时推送回调（默认空操作，装配时接 K 线推送发布器）。 */
    private final KlineUpdateHandler updateHandler;
    /** 逐条只更新该周期，更高的周期由已完成的它聚合而来。 */
    private final KlineInterval baseInterval;
    private final List<KlineInterval> higherIntervals;

    /**
     * 待落库的最新 K 线快照，key 为 {@code (symbolId, interval, bucketStartMicros)}。
     *
     * <p>消费线程只做 put（同一 bucket 后写覆盖先写），刷新线程整批写入。
     * ConcurrentHashMap 保证跨线程可见性；刷新线程只删除“仍是本次写入那一份”的条目，
     * 避免刷新期间消费线程写入的新快照被误删。</p>
     */
    private final ConcurrentHashMap<BucketKey, Kline> pendingKlines = new ConcurrentHashMap<>();

    /** 已落库 K 线对应的锚点，等刷新线程写入；只在 {@link #flushMonitor} 内访问。 */
    private final Map<KlineKey, Long> pendingAnchors = new HashMap<>();

    /** 已经成功写入的锚点 bucket，避免每个刷新间隔重复覆盖同一行。 */
    private final Map<KlineKey, Long> writtenAnchors = new HashMap<>();

    /** 串行化刷新与管理端清空，避免清空 K 线后又被旧的刷新批次写回。 */
    private final Object flushMonitor = new Object();

    private final AtomicBoolean started = new AtomicBoolean();
    private final AtomicBoolean closed = new AtomicBoolean();
    private volatile ScheduledExecutorService flusher;

    private final AtomicLong ticks = new AtomicLong();
    private final AtomicLong duplicateTicks = new AtomicLong();
    private final AtomicLong lateTicks = new AtomicLong();
    private final AtomicLong flushedKlines = new AtomicLong();
    private final AtomicLong flushErrors = new AtomicLong();
    private volatile long lastFlushMicros;

    public KlineServiceImpl(
            KlineAggregator aggregator,
            KlineRepository repository,
            SymbolNames symbols,
            long flushIntervalMs) {
        this(aggregator, repository, symbols, flushIntervalMs, KlineUpdateHandler.NOOP);
    }

    public KlineServiceImpl(
            KlineAggregator aggregator,
            KlineRepository repository,
            SymbolNames symbols,
            long flushIntervalMs,
            KlineUpdateHandler updateHandler) {
        if (aggregator == null) {
            throw new IllegalArgumentException("aggregator must not be null");
        }
        if (repository == null) {
            throw new IllegalArgumentException("repository must not be null");
        }
        if (flushIntervalMs < 1L) {
            throw new IllegalArgumentException("flushIntervalMs must be >= 1: " + flushIntervalMs);
        }
        this.aggregator = aggregator;
        this.repository = repository;
        this.symbols = symbols == null ? SymbolNames.fromMap(Map.of()) : symbols;
        this.flushIntervalMs = flushIntervalMs;
        this.updateHandler = updateHandler == null ? KlineUpdateHandler.NOOP : updateHandler;
        List<KlineInterval> intervals = aggregator.intervals();
        KlineInterval base = intervals.contains(KlineInterval.ONE_MINUTE)
                ? KlineInterval.ONE_MINUTE
                : intervals.get(0);
        this.baseInterval = base;
        this.higherIntervals = intervals.stream()
                .filter(interval -> interval != base)
                .toList();
    }

    /** 启动 K 线刷新线程；固定延迟调度，单线程，不与其他模块的定时任务抢线程。 */
    @Override
    public void start() {
        if (closed.get()) {
            throw new IllegalStateException("kline service is closed");
        }
        if (!started.compareAndSet(false, true)) {
            return;
        }
        ScheduledExecutorService executor = Executors.newSingleThreadScheduledExecutor(runnable -> {
            Thread thread = new Thread(runnable, FLUSH_THREAD_NAME);
            thread.setDaemon(true);
            return thread;
        });
        flusher = executor;
        executor.scheduleWithFixedDelay(
                this::flushSafely, flushIntervalMs, flushIntervalMs, TimeUnit.MILLISECONDS);
    }

    /** 停机前再刷一次，尽量不丢最后一个间隔内的快照；宕机场景仍会丢最多一个间隔。 */
    @Override
    public void close() {
        if (!closed.compareAndSet(false, true)) {
            return;
        }
        ScheduledExecutorService executor = flusher;
        if (executor != null) {
            executor.shutdown();
            try {
                if (!executor.awaitTermination(5, TimeUnit.SECONDS)) {
                    executor.shutdownNow();
                }
            } catch (InterruptedException ex) {
                Thread.currentThread().interrupt();
                executor.shutdownNow();
            }
        }
        flushSafely();
    }

    @Override
    public void clearWriteState() {
        synchronized (flushMonitor) {
            pendingKlines.clear();
            pendingAnchors.clear();
            writtenAnchors.clear();
        }
    }

    @Override
    public void onTick(int slot, long position, MarketDataTick tick) {
        if (tick == null) {
            throw new IllegalArgumentException("market data tick must not be null");
        }
        if (slot < 0) {
            throw new IllegalArgumentException("slot must be >= 0: " + slot);
        }
        if (position < 0L) {
            throw new IllegalArgumentException("position must be >= 0: " + position);
        }
        if (tick.symbolId() <= 0) {
            throw new IllegalArgumentException("invalid symbolId: " + tick.symbolId());
        }
        if (tick.timestampMicros() <= 0L) {
            throw new IllegalArgumentException("invalid timestampMicros: " + tick.timestampMicros());
        }
        ticks.incrementAndGet();
        String symbol = symbols.name(tick.symbolId());
        int symbolId = tick.symbolId();
        long bucketStartMicros = baseInterval.bucketStart(tick.timestampMicros());
        KlineKey key = new KlineKey(symbolId, baseInterval);

        // 本批次内先在本地状态上计算，全部成功后再合并到待刷新的内存缓存并提交给 aggregator；
        // 中途异常时 aggregator / pendingKlines 都不变，不会重复累计。
        Map<KlineKey, Kline> working = new HashMap<>();
        Set<KlineKey> resolved = new HashSet<>();
        Map<BucketKey, Kline> batchPending = new LinkedHashMap<>();
        Map<KlineKey, Long> restoredAnchors = new HashMap<>();

        Kline current = resolveCurrent(
                key, bucketStartMicros, slot, position,
                working, resolved, restoredAnchors, batchPending, symbol);
        if (current != null
                && current.bucketStartMicros() == bucketStartMicros
                && current.alreadyIncludes(slot, position)) {
            // 该消息已经聚合过（重投 / 重启重放），跳过；把恢复出的当前线写回内存缓存，
            // 避免下一条行情重复查库恢复。
            duplicateTicks.incrementAndGet();
            working.values().forEach(aggregator::commit);
            return;
        }

        boolean skip = false;
        if (current == null) {
            Long anchorBucket = restoredAnchors.get(key);
            if (anchorBucket != null && bucketStartMicros < anchorBucket) {
                lateTicks.incrementAndGet();
                skip = true;
            }
        } else if (current.bucketStartMicros() < bucketStartMicros) {
            // 基准线完成：先合并到更高周期，再为中间没有成交的基准周期补平线。
            // 平线量为 0，不改变高周期 OHLC；高周期自己的 flatsUntil 会补空 bucket。
            finalizeBaseBar(current, working, resolved, restoredAnchors, batchPending);
            List<Kline> flatKlines = aggregator.flatsUntil(
                    current, baseInterval, bucketStartMicros, slot, position);
            for (Kline flat : flatKlines) {
                batchPending.put(
                        new BucketKey(symbolId, baseInterval, flat.bucketStartMicros()), flat);
            }
        }

        if (!skip) {
            Kline next = aggregator.next(
                    current, tick, symbol, baseInterval, bucketStartMicros, slot, position);
            if (next == null) {
                lateTicks.incrementAndGet();
            } else {
                working.put(key, next);
                batchPending.put(new BucketKey(symbolId, baseInterval, bucketStartMicros), next);
            }
        }

        // 计算全部成功后一次性合并；此后由后台刷新线程按间隔落库。
        pendingKlines.putAll(batchPending);
        working.values().forEach(aggregator::commit);
        // 提交后把变化的内存快照回调给实时推送端（非阻塞；回调异常不影响消费线程）。
        // batchPending 按产生顺序排列，同一 (symbol, interval) 的最后一条是最新 bucket。
        for (Kline kline : batchPending.values()) {
            try {
                updateHandler.onKline(kline);
            } catch (RuntimeException ex) {
                LOG.log(Level.WARNING,
                        "kline update handler failed: symbolId=" + kline.symbolId()
                                + " interval=" + kline.interval().label() + " cause=" + ex, ex);
            }
        }
    }

    /**
     * 取某周期当前的 K 线；内存未命中时从存储恢复。
     *
     * <p>锚点记入 {@code restoredAnchors}，用于迟到行情 / 迟到基准线判断。</p>
     */
    private Kline resolveCurrent(
            KlineKey key,
            long bucketStartMicros,
            int slot,
            long position,
            Map<KlineKey, Kline> working,
            Set<KlineKey> resolved,
            Map<KlineKey, Long> restoredAnchors,
            Map<BucketKey, Kline> pending,
            String symbol) {
        if (resolved.contains(key)) {
            return working.get(key);
        }
        resolved.add(key);
        Kline current = aggregator.current(key.symbolId(), key.interval());
        if (current == null) {
            Restored restored = restoreFromStore(
                    key, bucketStartMicros, slot, position, pending, symbol);
            if (restored.anchorBucket() != null) {
                restoredAnchors.put(key, restored.anchorBucket());
            }
            current = restored.current();
        }
        if (current != null) {
            working.put(key, current);
        }
        return current;
    }

    /**
     * 把一根已完成的基准周期线合并到全部高周期。
     *
     * <p>同一条行情可能因重投被再次处理：高周期当前 K 线的水位已经覆盖该基准线时直接跳过，
     * 保证重投不重复累计。高周期中间没有成交的 bucket 先补成平线。</p>
     */
    private void finalizeBaseBar(
            Kline baseBar,
            Map<KlineKey, Kline> working,
            Set<KlineKey> resolved,
            Map<KlineKey, Long> restoredAnchors,
            Map<BucketKey, Kline> pending) {
        int slot = baseBar.sourceSlot();
        long position = baseBar.sourcePosition();
        for (KlineInterval interval : higherIntervals) {
            long bucketStartMicros = interval.bucketStart(baseBar.bucketStartMicros());
            KlineKey key = new KlineKey(baseBar.symbolId(), interval);
            Kline current = resolveCurrent(
                    key, bucketStartMicros, slot, position,
                    working, resolved, restoredAnchors, pending, baseBar.symbol());
            if (current == null) {
                Long anchorBucket = restoredAnchors.get(key);
                if (anchorBucket != null && bucketStartMicros < anchorBucket) {
                    continue;
                }
            } else {
                if (current.bucketStartMicros() > bucketStartMicros) {
                    // 这根基准线早于高周期当前 bucket，属于迟到数据。
                    continue;
                }
                if (current.bucketStartMicros() == bucketStartMicros
                        && current.alreadyIncludes(slot, position)) {
                    // 这根基准线已经合并过（重投），跳过。
                    continue;
                }
                if (current.bucketStartMicros() < bucketStartMicros) {
                    for (Kline flat : aggregator.flatsUntil(
                            current, interval, bucketStartMicros, slot, position)) {
                        pending.put(
                                new BucketKey(
                                        baseBar.symbolId(), interval, flat.bucketStartMicros()),
                                flat);
                    }
                }
            }
            Kline merged = aggregator.mergeBaseBar(
                    current, baseBar, interval, bucketStartMicros, slot, position);
            if (merged == null) {
                continue;
            }
            working.put(key, merged);
            pending.put(new BucketKey(baseBar.symbolId(), interval, bucketStartMicros), merged);
        }
    }

    /**
     * 内存中没有当前 K 线时，从存储恢复聚合位置。
     *
     * <p>有锚点：读取 {@code [锚点 bucket, 行情 bucket]} 内已有的 K 线。行情 bucket 已有快照
     * 则返回它，由调用方更新；行情 bucket 晚于锚点但还没有快照时，返回锚点之后最近一根
     * K 线作为“上一根”，让新 K 线沿用它的 close 作为 open；锚点之后、行情 bucket 之前
     * 没有成交的 bucket 生成平线快照放入 {@code pending}，已存在的快照不覆盖，因此锚点没来
     * 得及推进（进程崩溃 / 写库失败）时重投也不会把真实 K 线冲成平线。行情 bucket 早于
     * 锚点时返回锚点 bucket 的快照，让迟到行情按“早于当前 bucket”处理。</p>
     *
     * <p>没有锚点：锚点表刚上线 / 锚点丢失时库里可能已有历史 K 线，读取该
     * {@code (symbol, interval)} 最新的一根作为“上一根”。行情 bucket 更晚时由调用方补平
     * 中间的空柱并以它的 close 续线开盘；行情 bucket 相同则更新已有快照，更早则按迟到
     * 行情忽略。只有库里一根 K 线都没有时才是真正的新线。对应的 K 线刷新成功后由刷新线程
     * 推进锚点。</p>
     *
     * <p>存储不可用（QuestDB 未启动 / 网络故障）时记录警告并返回空状态，行情按纯内存
     * 聚合继续，不阻塞消费线程；恢复后由刷新线程把内存快照写回。</p>
     */
    private Restored restoreFromStore(
            KlineKey key,
            long bucketStartMicros,
            int slot,
            long position,
            Map<BucketKey, Kline> pending,
            String symbol) {
        int symbolId = key.symbolId();
        KlineInterval interval = key.interval();
        try {
            KlineAnchor anchor = repository.findAnchor(symbolId, interval);
            if (anchor == null) {
                Kline latest = repository.findLatestKline(symbolId, interval);
                return new Restored(latest, null);
            }

            long anchorBucket = anchor.bucketStartMicros();
            long upper = Math.max(anchorBucket, bucketStartMicros);
            List<Kline> existing = repository.findKlinesBetween(
                    symbolId, interval, anchorBucket, upper);
            Map<Long, Kline> byBucket = new HashMap<>();
            for (Kline kline : existing) {
                // 同一 bucket 按 updated_at 倒序排列，保留第一行即最新快照。
                byBucket.putIfAbsent(kline.bucketStartMicros(), kline);
            }

            Kline previous = null;
            for (long cursor = anchorBucket;
                 cursor < bucketStartMicros;
                 cursor = interval.nextBucket(cursor)) {
                Kline stored = byBucket.get(cursor);
                if (stored != null) {
                    previous = stored;
                } else if (previous != null) {
                    pending.put(
                            new BucketKey(symbolId, interval, cursor),
                            Kline.flat(
                                    symbolId, symbol, interval, cursor,
                                    previous.closePrice(), slot, position));
                }
            }
            Kline current;
            if (bucketStartMicros < anchorBucket) {
                current = byBucket.get(anchorBucket);
            } else {
                current = byBucket.get(bucketStartMicros);
                if (current == null && previous != null) {
                    // 行情 bucket 还没有快照：返回最近一根已有 K 线作为“上一根”，
                    // 新建 K 线时 open 取其 close，保证进程重启后续线规则不变。
                    current = previous;
                }
            }
            return new Restored(current, anchorBucket);
        } catch (RuntimeException ex) {
            LOG.log(Level.WARNING,
                    "kline restore failed, continue in-memory: symbolId=" + symbolId
                            + " interval=" + interval.label() + " cause=" + ex, ex);
            return new Restored(null, null);
        }
    }

    /**
     * 把待落库的 K 线快照整批写入存储，成功后推进锚点。
     *
     * <p>每个 bucket 只写最新一份快照；写库失败时快照保留在内存，下一个刷新间隔重试。
     * 先写 K 线再写锚点，且只有 K 线写成功后才把对应 bucket 加入锚点，保证锚点不领先于
     * 已持久化的快照。公开便于单测与运维手工触发一次刷新。</p>
     */
    public void flushPending() {
        synchronized (flushMonitor) {
            List<Map.Entry<BucketKey, Kline>> snapshot =
                    new ArrayList<>(pendingKlines.entrySet());
            if (!snapshot.isEmpty()) {
                List<Kline> klines = new ArrayList<>(snapshot.size());
                for (Map.Entry<BucketKey, Kline> entry : snapshot) {
                    klines.add(entry.getValue());
                }
                repository.insertKlines(klines);
                for (Kline kline : klines) {
                    // 只删除仍是本次写入的那份快照：刷新期间消费线程可能已经 put 了更新的
                    // 版本，它必须留在 pendingKlines 里等下一个间隔。
                    BucketKey key = new BucketKey(
                            kline.symbolId(), kline.interval(), kline.bucketStartMicros());
                    pendingKlines.remove(key, kline);
                    pendingAnchors.merge(
                            new KlineKey(kline.symbolId(), kline.interval()),
                            kline.bucketStartMicros(), Math::max);
                }
                flushedKlines.addAndGet(klines.size());
            }

            if (pendingAnchors.isEmpty()) {
                lastFlushMicros = nowMicros();
                return;
            }
            List<KlineAnchor> anchors = new ArrayList<>(pendingAnchors.size());
            for (Map.Entry<KlineKey, Long> entry : pendingAnchors.entrySet()) {
                Long written = writtenAnchors.get(entry.getKey());
                if (written == null || entry.getValue() > written) {
                    anchors.add(new KlineAnchor(
                            entry.getKey().symbolId(),
                            symbols.name(entry.getKey().symbolId()),
                            entry.getKey().interval(),
                            entry.getValue()));
                }
            }
            if (anchors.isEmpty()) {
                // 待写锚点都已被更新过的锚点覆盖，无需重复覆盖同一行。
                pendingAnchors.clear();
                lastFlushMicros = nowMicros();
                return;
            }
            repository.upsertAnchors(anchors);
            for (KlineAnchor anchor : anchors) {
                writtenAnchors.put(
                        new KlineKey(anchor.symbolId(), anchor.interval()),
                        anchor.bucketStartMicros());
            }
            // 锚点写入成功后清空待写标记；期间没有其它线程会修改 pendingAnchors。
            pendingAnchors.clear();
            lastFlushMicros = nowMicros();
        }
    }

    private void flushSafely() {
        try {
            flushPending();
        } catch (RuntimeException ex) {
            flushErrors.incrementAndGet();
            // 快照仍留在内存，下一个间隔继续重试；QuestDB 恢复后自动追上。
            LOG.log(Level.WARNING,
                    "kline flush failed, " + pendingKlines.size()
                            + " kline snapshot(s) kept for retry: " + ex, ex);
        }
    }

    @Override
    public List<Kline> klines(int symbolId, KlineInterval interval, int limit) {
        if (interval == null) {
            throw new IllegalArgumentException("interval is required");
        }
        return repository.findKlines(symbolId, interval, limit);
    }

    @Override
    public List<Kline> recentKlines(Integer symbolId, KlineInterval interval, int limit) {
        return repository.findRecentKlines(symbolId, interval, limit);
    }

    @Override
    public List<Kline> latestKlines(int symbolId) {
        List<Kline> latest = new ArrayList<>(aggregator.intervals().size());
        for (KlineInterval interval : aggregator.intervals()) {
            Kline current = aggregator.current(symbolId, interval);
            if (current != null) {
                latest.add(current);
            }
        }
        return List.copyOf(latest);
    }

    @Override
    public long clearKlines() {
        long deletedCount = repository.truncateKlines();
        // 锚点已随 K 线表一起清空，内存里的当前 K 线和待刷新快照也必须丢弃，
        // 否则清空后后台刷新线程会把旧快照重新写回。
        aggregator.clear();
        clearWriteState();
        return deletedCount;
    }

    @Override
    public String statusJson() {
        StringBuilder json = new StringBuilder(320);
        json.append("{\"intervals\":\"");
        List<KlineInterval> intervals = aggregator.intervals();
        for (int i = 0; i < intervals.size(); i++) {
            if (i > 0) {
                json.append(',');
            }
            json.append(intervals.get(i).label());
        }
        json.append("\",\"baseInterval\":\"").append(baseInterval.label())
                .append("\",\"flushIntervalMs\":").append(flushIntervalMs)
                .append(",\"ticks\":").append(ticks.get())
                .append(",\"duplicateTicks\":").append(duplicateTicks.get())
                .append(",\"lateTicks\":").append(lateTicks.get())
                .append(",\"pendingKlines\":").append(pendingKlines.size())
                .append(",\"flushedKlines\":").append(flushedKlines.get())
                .append(",\"flushErrors\":").append(flushErrors.get())
                .append(",\"lastFlushMicros\":").append(lastFlushMicros)
                .append('}');
        return json.toString();
    }

    private static long nowMicros() {
        return System.currentTimeMillis() * 1_000L;
    }

    private record KlineKey(int symbolId, KlineInterval interval) {
    }

    private record BucketKey(int symbolId, KlineInterval interval, long bucketStartMicros) {
    }

    /** 缓存未命中时恢复出的状态：当前 K 线（可能为 {@code null}）与库里的锚点 bucket。 */
    private record Restored(Kline current, Long anchorBucket) {
    }
}
