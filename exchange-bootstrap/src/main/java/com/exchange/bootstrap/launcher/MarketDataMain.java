package com.exchange.bootstrap.launcher;

import com.exchange.bootstrap.config.ServiceConfig;
import com.exchange.bootstrap.history.HistorySupport;
import com.exchange.bootstrap.history.TradeCacheWarmup;
import com.exchange.bootstrap.metrics.MetricsHttpServer;
import com.exchange.bootstrap.service.AeronSettings;
import com.exchange.common.kline.KlineRepository;
import com.exchange.history.QuestDbConfig;
import com.exchange.history.QuestDbKlineStore;
import com.exchange.marketdata.http.AdminKlineHttpHandler;
import com.exchange.marketdata.http.MarketDataKlineHttpHandler;
import com.exchange.marketdata.http.MarketDataTradeHttpHandler;
import com.exchange.marketdata.kline.InMemoryKlineRepository;
import com.exchange.marketdata.kline.KlineAggregator;
import com.exchange.marketdata.kline.KlineConfig;
import com.exchange.marketdata.kline.KlineServiceImpl;
import com.exchange.marketdata.kline.SymbolNames;
import com.exchange.marketdata.stream.KlineSnapshotPublisher;
import com.exchange.marketdata.stream.MarketDataTickConsumer;
import com.exchange.marketdata.stream.MarketDataTickHandler;
import com.exchange.marketdata.trade.RecentTradeCache;
import com.exchange.marketdata.trade.TradeStreamConsumer;
import com.exchange.transport.aeron.AeronSupport;
import com.sun.net.httpserver.HttpHandler;
import io.aeron.Aeron;
import java.lang.System.Logger;
import java.lang.System.Logger.Level;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.function.Supplier;

/**
 * Market data 服务：订阅 Order update 线程发送的共享行情队列
 * （{@code marketdata.stream}，默认 Stream 1700），解码聚合行情并交给 K 线聚合器；
 * 同时订阅各 Order Slot 的成交历史流（{@code order-slot-N-trade-aeron}，默认 1400+N）
 * 维护每个交易对的最新成交内存缓存。
 *
 * <p>K 线实现移植自 Matching Engine 行情模块：逐条行情只更新基准周期（默认 1m），
 * 基准线完成后合并到更高周期（{@code marketdata.kline.intervals}）；内存快照由后台线程每
 * {@code marketdata.kline.flush-interval-ms}（默认 1000ms）批量写入 QuestDB 的
 * {@code mf_kline} / {@code mf_kline_anchor}（建表见 {@code HistorySchema}）。每次内存
 * K 线变化还会以 {@code KlineSnapshotCodec} 非阻塞发到 {@code kline-aeron}（默认 Stream 1900），
 * 由 websocket 模块随盘口帧实时推送给交易页。QuestDB 连接与 {@code symbolId → symbol} 映射
 * 复用 {@code config/history.properties}；{@code marketdata.kline.questdb.enabled=false} 或
 * QuestDB 未启用时降级为内存存储（仍可聚合 / 查询，进程重启不保留）。</p>
 *
 * <p>HTTP（默认端口 9107）：{@code /marketdata}、{@code /marketdata/klines}、
 * {@code /marketdata/trades} 观测；{@code GET /api/marketdata/klines}、
 * {@code GET /api/marketdata/klines/latest}、{@code GET /api/marketdata/trades} 行情查询；
 * {@code GET/DELETE /api/admin/klines} 管理端查询与清空。</p>
 */
public final class MarketDataMain {

    private static final Logger LOG = System.getLogger(MarketDataMain.class.getName());
    private static final int DEFAULT_METRICS_PORT = 9107;

    private MarketDataMain() {
    }

    public static void main(String[] args) throws Exception {
        ServiceConfig config = ServiceConfig.load("marketdata");
        // 行情队列拓扑与 Order/History 共用 config/order.properties（aeron.dir/channel/streams）。
        AeronSettings settings = AeronSettings.from(ServiceConfig.load("order"));
        // QuestDB 实例与 symbolId 映射和 history 保持同一份配置（history.questdb.* / history.symbols）。
        QuestDbConfig questDb = HistorySupport.config();
        SymbolNames symbols = SymbolNames.fromMap(questDb.symbols());

        boolean klineEnabled = config.getBoolean("marketdata.kline.enabled", true);
        KlineConfig klineConfig = null;
        KlineRepository klineRepository = null;
        boolean questDbKlines = false;
        if (klineEnabled) {
            long flushIntervalMs = parseLong(
                    config.get("marketdata.kline.flush-interval-ms",
                            Long.toString(KlineConfig.DEFAULT_FLUSH_INTERVAL_MS)),
                    "marketdata.kline.flush-interval-ms");
            klineConfig = KlineConfig.parse(
                    config.get("marketdata.kline.intervals", KlineConfig.DEFAULT_INTERVALS),
                    flushIntervalMs);
            questDbKlines = config.getBoolean("marketdata.kline.questdb.enabled", true)
                    && questDb.enabled();
            klineRepository = questDbKlines
                    ? new QuestDbKlineStore(questDb)
                    : new InMemoryKlineRepository();
        }

        RecentTradeCache tradeCache = new RecentTradeCache();
        int[] tradeStreamIds = new int[settings.orderSlotCount()];
        for (int slot = 0; slot < tradeStreamIds.length; slot++) {
            tradeStreamIds[slot] = settings.orderTradeStream(slot);
        }

        Aeron aeron = AeronSupport.connect(settings.aeronDir());
        KlineServiceImpl klineService = null;
        KlineSnapshotPublisher klinePublisher = null;
        MarketDataTickConsumer consumer = null;
        TradeStreamConsumer tradeConsumer = null;
        MetricsHttpServer metrics = null;
        try {
            if (klineEnabled) {
                klinePublisher = new KlineSnapshotPublisher(
                        aeron.addPublication(settings.channel(), settings.klineStream()));
                klineService = new KlineServiceImpl(
                        new KlineAggregator(klineConfig.intervals()),
                        klineRepository,
                        symbols,
                        klineConfig.flushIntervalMs(),
                        klinePublisher);
                klineService.start();
            }
            // 最新成交缓存消费者：复用 Order 成交历史流做只读扇出，不改变 history 的归档链路。
            tradeConsumer = new TradeStreamConsumer(
                    aeron, settings.channel(), tradeStreamIds, tradeCache);
            tradeConsumer.start();
            // 预热最近成交（后台线程；QuestDB 未启用/不可用不影响服务启动）。
            TradeCacheWarmup.warmAsync(tradeCache, questDb, LOG);

            final KlineServiceImpl service = klineService;
            final RecentTradeCache finalTradeCache = tradeCache;
            final TradeStreamConsumer startedTradeConsumer = tradeConsumer;
            final KlineConfig finalKlineConfig = klineConfig;
            final KlineRepository finalRepository = klineRepository;
            final boolean finalQuestDbKlines = questDbKlines;
            final KlineSnapshotPublisher finalKlinePublisher = klinePublisher;

            MarketDataTickHandler tickHandler = service == null
                    ? (slot, position, tick) -> { }
                    : service::onTick;
            consumer = new MarketDataTickConsumer(
                    aeron, settings.channel(), settings.marketDataStream(), tickHandler);
            consumer.start();
            MarketDataTickConsumer startedConsumer = consumer;

            Map<String, Supplier<String>> jsonEndpoints = new LinkedHashMap<>();
            jsonEndpoints.put("/marketdata", startedConsumer::statusJson);
            jsonEndpoints.put("/marketdata/trades",
                    () -> tradeStatusJson(finalTradeCache, startedTradeConsumer));
            Map<String, HttpHandler> handlers = new LinkedHashMap<>();
            handlers.put(
                    "/api/marketdata/trades",
                    new MarketDataTradeHttpHandler(finalTradeCache, symbols));
            if (service != null) {
                jsonEndpoints.put("/marketdata/klines", service::statusJson);
                handlers.put(
                        "/api/marketdata/klines",
                        new MarketDataKlineHttpHandler(
                                service, symbols, MarketDataKlineHttpHandler.Mode.QUERY));
                handlers.put(
                        "/api/marketdata/klines/latest",
                        new MarketDataKlineHttpHandler(
                                service, symbols, MarketDataKlineHttpHandler.Mode.LATEST));
                handlers.put(
                        "/api/admin/klines",
                        new AdminKlineHttpHandler(service, symbols));
            }
            metrics = MetricsHttpServer.start(
                    config.getInt("metrics.port", DEFAULT_METRICS_PORT),
                    jsonEndpoints,
                    handlers);
            LOG.log(Level.INFO,
                    "marketdata service listening: dir={0} channel={1} marketDataStream={2} "
                            + "klineStream={3} tradeStreams={4}~{5} metricsPort={6} "
                            + "kafkaEnabled={7} klineEnabled={8} klineIntervals={9} "
                            + "klineStore={10} klineFlushMs={11}",
                    settings.aeronDir(), settings.channel(),
                    Integer.toString(settings.marketDataStream()),
                    Integer.toString(settings.klineStream()),
                    Integer.toString(tradeStreamIds[0]),
                    Integer.toString(tradeStreamIds[tradeStreamIds.length - 1]),
                    Integer.toString(metrics.port()),
                    Boolean.toString(config.getBoolean("exchange.kafka.enabled", false)),
                    Boolean.toString(service != null),
                    finalKlineConfig == null ? "-" : finalKlineConfig.intervals().toString(),
                    service == null ? "disabled"
                            : (finalQuestDbKlines ? "questdb(mf_kline)" : "memory"),
                    finalKlineConfig == null ? "-"
                            : Long.toString(finalKlineConfig.flushIntervalMs()));
        } catch (RuntimeException e) {
            closeQuietly(metrics, "metrics");
            closeQuietly(consumer, "marketdata-tick-consumer");
            closeQuietly(tradeConsumer, "trade-stream-consumer");
            closeQuietly(klineService, "kline-service");
            closeQuietly(klinePublisher, "kline-snapshot-publisher");
            closeQuietly(klineRepository, "kline-repository");
            closeQuietly(aeron, "aeron");
            throw e;
        }
        MarketDataTickConsumer finalConsumer = consumer;
        TradeStreamConsumer finalTradeConsumer = tradeConsumer;
        KlineServiceImpl finalService = klineService;
        KlineSnapshotPublisher finalPublisher = klinePublisher;
        KlineRepository finalRepository = klineRepository;
        MetricsHttpServer finalMetrics = metrics;
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            closeQuietly(finalMetrics, "metrics");
            closeQuietly(finalConsumer, "marketdata-tick-consumer");
            closeQuietly(finalTradeConsumer, "trade-stream-consumer");
            // 先停消费与刷新线程（停机前再刷一次），再关闭推送发布、存储连接与 Aeron。
            closeQuietly(finalService, "kline-service");
            closeQuietly(finalPublisher, "kline-snapshot-publisher");
            closeQuietly(finalRepository, "kline-repository");
            closeQuietly(aeron, "aeron");
        }, "marketdata-shutdown"));
        new CountDownLatch(1).await();
    }

    private static String tradeStatusJson(
            RecentTradeCache cache, TradeStreamConsumer consumer) {
        return "{\"cachedTrades\":" + cache.size()
                + ",\"consumer\":" + consumer.statusJson() + "}";
    }

    private static long parseLong(String raw, String key) {
        try {
            return Long.parseLong(raw.strip());
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("invalid " + key + ": " + raw, e);
        }
    }

    private static void closeQuietly(AutoCloseable closeable, String name) {
        if (closeable == null) {
            return;
        }
        try {
            closeable.close();
        } catch (Exception e) {
            LOG.log(Level.WARNING, "failed to close " + name, e);
        }
    }
}
