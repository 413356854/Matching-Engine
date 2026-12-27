package com.exchange.websocket.service;

import com.exchange.common.kline.KlineSnapshot;
import com.exchange.common.market.OrderBookSnapshot;
import com.exchange.common.time.HighResClock;
import com.exchange.marketdata.trade.RecentTradeCache;
import com.exchange.marketdata.trade.TradeRecord;
import com.exchange.marketdata.vo.KlineView;
import com.exchange.marketdata.vo.TradeView;
import com.exchange.websocket.service.OrderBookSubscriptionRegistry.Subscriber;
import com.exchange.websocket.vo.OrderBookMessage;
import io.netty.channel.Channel;
import java.lang.System.Logger;
import java.lang.System.Logger.Level;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

/**
 * 盘口定时推送：默认每 200ms 把订阅交易对的最新盘口快照、最新成交与各周期最新 K 线推给
 * 订阅连接（移植自 Matching Engine websocket 模块的 OrderBookPushService）。
 *
 * <p>数据来源是进程内缓存：盘口来自 {@link OrderBookSnapshotCache}（Order update 线程发到
 * {@code orderbook-aeron} 队列的前 N 档快照），最新成交来自 {@link RecentTradeCache}
 * （消费 {@code order-slot-N-trade-aeron} 成交历史流），最新 K 线来自
 * {@link KlineSnapshotCache}（消费 marketdata 发到 {@code kline-aeron} 的当前 K 线快照）；
 * 推送线程不访问撮合引擎，也不查数据库。</p>
 *
 * <p>同一推送周期内相同 {@code (symbolId, depth)} 的订阅只构造一次消息、只序列化一次，
 * 再发送给所有订阅该组合的连接；没有订阅时完全不构造消息。附加数据（成交 / K 线）读取
 * 失败不影响盘口下发。</p>
 */
public final class OrderBookPushService implements AutoCloseable {

    private static final Logger LOG = System.getLogger(OrderBookPushService.class.getName());

    private final OrderBookSnapshotCache cache;
    private final RecentTradeCache tradeCache;
    private final KlineSnapshotCache klineCache;
    private final OrderBookSubscriptionRegistry registry;
    private final OrderBookMessageCodec codec;
    private final OrderBookSessionSender sender;
    private final long intervalMs;
    private final ScheduledExecutorService scheduler;
    private final AtomicLong pushRounds = new AtomicLong();
    private final AtomicLong framesSent = new AtomicLong();
    private boolean started;
    private volatile boolean closed;

    public OrderBookPushService(
            OrderBookSnapshotCache cache,
            RecentTradeCache tradeCache,
            KlineSnapshotCache klineCache,
            OrderBookSubscriptionRegistry registry,
            OrderBookMessageCodec codec,
            OrderBookSessionSender sender,
            long intervalMs) {
        if (cache == null || tradeCache == null || klineCache == null
                || registry == null || codec == null || sender == null) {
            throw new IllegalArgumentException("push service dependencies must not be null");
        }
        if (intervalMs <= 0L) {
            throw new IllegalArgumentException("intervalMs must be > 0: " + intervalMs);
        }
        this.cache = cache;
        this.tradeCache = tradeCache;
        this.klineCache = klineCache;
        this.registry = registry;
        this.codec = codec;
        this.sender = sender;
        this.intervalMs = intervalMs;
        this.scheduler = Executors.newSingleThreadScheduledExecutor(runnable -> {
            Thread thread = new Thread(runnable, "orderbook-ws-push");
            thread.setDaemon(true);
            return thread;
        });
    }

    /** 启动固定频率推送线程；重复调用无副作用。 */
    public synchronized void start() {
        if (started || closed) {
            return;
        }
        started = true;
        scheduler.scheduleAtFixedRate(
                this::runScheduledPush, intervalMs, intervalMs, TimeUnit.MILLISECONDS);
    }

    /** 订阅成功后的首帧：不必等下一个定时周期。 */
    public void pushNow(Channel channel, int symbolId, String symbol, int depth) {
        String payload = buildPayload(symbolId, symbol, depth);
        sender.send(channel, payload);
        framesSent.incrementAndGet();
    }

    /** 执行一轮推送（定时线程调用；公开给测试做确定性验证）。 */
    public void pushSubscribedBooks() {
        List<Subscriber> subscribers = registry.subscribers();
        if (subscribers.isEmpty()) {
            return;
        }
        Map<BookKey, List<Subscriber>> groups = new LinkedHashMap<>();
        for (Subscriber subscriber : subscribers) {
            BookKey key = new BookKey(
                    subscriber.symbolId(), subscriber.symbol(), subscriber.depth());
            groups.computeIfAbsent(key, ignored -> new ArrayList<>()).add(subscriber);
        }
        for (Map.Entry<BookKey, List<Subscriber>> entry : groups.entrySet()) {
            BookKey key = entry.getKey();
            String payload;
            try {
                payload = buildPayload(key.symbolId(), key.symbol(), key.depth());
            } catch (RuntimeException ex) {
                LOG.log(Level.WARNING,
                        "failed to build order book snapshot for " + key.symbol(), ex);
                continue;
            }
            for (Subscriber subscriber : entry.getValue()) {
                sender.send(subscriber.channel(), payload);
                framesSent.incrementAndGet();
            }
        }
        pushRounds.incrementAndGet();
    }

    private void runScheduledPush() {
        try {
            pushSubscribedBooks();
        } catch (RuntimeException ex) {
            // 单轮异常不能终止定时任务。
            LOG.log(Level.WARNING, "order book websocket push round failed", ex);
        }
    }

    /** 同一帧只构造一次盘口 + 最新成交 + 最新 K 线；尚未收到快照时推送空的买卖梯。 */
    private String buildPayload(int symbolId, String symbol, int depth) {
        long nowMicros = HighResClock.epochMicros();
        OrderBookSnapshot snapshot = cache.getOrEmpty(symbolId, nowMicros);
        List<TradeView> trades;
        try {
            List<TradeRecord> records = tradeCache.recent(symbolId, RecentTradeCache.CAPACITY);
            List<TradeView> views = new ArrayList<>(records.size());
            for (TradeRecord record : records) {
                views.add(TradeView.from(record, symbol));
            }
            trades = views;
        } catch (RuntimeException ex) {
            LOG.log(Level.WARNING, "failed to read recent trades for " + symbol, ex);
            trades = List.of();
        }
        List<KlineView> klines;
        try {
            List<KlineSnapshot> snapshots = klineCache.latest(symbolId);
            List<KlineView> views = new ArrayList<>(snapshots.size());
            for (KlineSnapshot kline : snapshots) {
                views.add(KlineView.from(kline, symbol));
            }
            klines = views;
        } catch (RuntimeException ex) {
            LOG.log(Level.WARNING, "failed to read latest klines for " + symbol, ex);
            klines = List.of();
        }
        return codec.write(OrderBookMessage.snapshot(snapshot, symbol, depth, trades, klines));
    }

    public long intervalMs() {
        return intervalMs;
    }

    public long pushRounds() {
        return pushRounds.get();
    }

    public long framesSent() {
        return framesSent.get();
    }

    @Override
    public synchronized void close() {
        if (closed) {
            return;
        }
        closed = true;
        started = false;
        scheduler.shutdownNow();
    }

    private record BookKey(int symbolId, String symbol, int depth) {
    }
}
