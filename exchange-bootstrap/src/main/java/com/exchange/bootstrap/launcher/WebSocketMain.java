package com.exchange.bootstrap.launcher;

import com.exchange.bootstrap.config.MarketRegistry;
import com.exchange.bootstrap.config.ServiceConfig;
import com.exchange.bootstrap.history.HistorySupport;
import com.exchange.bootstrap.history.TradeCacheWarmup;
import com.exchange.bootstrap.metrics.MetricsHttpServer;
import com.exchange.bootstrap.service.AeronSettings;
import com.exchange.marketdata.kline.KlineConfig;
import com.exchange.marketdata.trade.RecentTradeCache;
import com.exchange.marketdata.trade.TradeStreamConsumer;
import com.exchange.transport.aeron.AeronSupport;
import com.exchange.websocket.OrderBookWebSocketServer;
import com.exchange.websocket.config.WebSocketProperties;
import com.exchange.websocket.service.KlineSnapshotCache;
import com.exchange.websocket.service.KlineSnapshotConsumer;
import com.exchange.websocket.service.OrderBookSnapshotCache;
import com.exchange.websocket.service.OrderBookSnapshotConsumer;
import com.exchange.websocket.service.OrderNotificationConsumer;
import com.exchange.websocket.service.SymbolDirectory;
import io.aeron.Aeron;
import java.lang.System.Logger;
import java.lang.System.Logger.Level;
import java.util.Map;
import java.util.concurrent.CountDownLatch;

/**
 * WebSocket 行情推送服务：消费 Order update 线程发到 {@code orderbook-aeron}
 * （默认 Stream 1800）的前 N 档盘口快照、成交历史流 {@code order-slot-N-trade-aeron}
 * （默认 Stream 1400+N）的最新成交、marketdata 发到 {@code kline-aeron}
 * （默认 Stream 1900）的最新 K 线快照，以及 Order update 线程发到 {@code order-notify-aeron}
 * （默认 Stream 1950）的委托通知，写入内存缓存并按固定周期随盘口帧推送给订阅用户；
 * 委托通知按已订阅 userId 推送，无订阅用户直接丢弃（复用 WAL 模块内嵌 Aeron MediaDriver）。
 *
 * <p>配置：{@code config/websocket.properties}（端口、路径、推送间隔、档位数、Origin 白名单、
 * 观测端口）；Aeron 拓扑与 {@code config/order.properties} 共用（{@code aeron.dir} /
 * {@code aeron.channel} / {@code orderbook.stream} / {@code order.trade-stream-base} /
 * {@code kline.stream}），交易对名称映射复用 {@code config/market.properties}
 * （{@code market.symbols}），K 线周期列表复用 {@code config/marketdata.properties}。</p>
 *
 * <p>观测端点（默认端口 9109）：{@code /health}、{@code /metrics}、
 * {@code GET /websocket}（订阅数、推送轮次、盘口/成交/K 线消费进度）。</p>
 */
public final class WebSocketMain {

    private static final Logger LOG = System.getLogger(WebSocketMain.class.getName());
    private static final int DEFAULT_METRICS_PORT = 9_109;

    private WebSocketMain() {
    }

    public static void main(String[] args) throws Exception {
        ServiceConfig config = ServiceConfig.load("websocket");
        // Aeron 拓扑与 Order/MarketData 共用 config/order.properties，避免 Stream 配置不一致。
        AeronSettings settings = AeronSettings.from(ServiceConfig.load("order"));
        ServiceConfig marketDataConfig = ServiceConfig.load("marketdata");
        KlineConfig klineConfig = KlineConfig.parse(
                marketDataConfig.get("marketdata.kline.intervals", KlineConfig.DEFAULT_INTERVALS),
                KlineConfig.DEFAULT_FLUSH_INTERVAL_MS);
        MarketRegistry market = MarketRegistry.load();
        SymbolDirectory symbols = SymbolDirectory.fromNames(market.symbols());
        WebSocketProperties properties = new WebSocketProperties(
                config.getInt("websocket.port", WebSocketProperties.DEFAULT_PORT),
                config.get("websocket.path", WebSocketProperties.DEFAULT_PATH),
                config.getInt("websocket.push-interval-ms",
                        WebSocketProperties.DEFAULT_PUSH_INTERVAL_MS),
                config.getInt("websocket.default-depth",
                        WebSocketProperties.DEFAULT_DEPTH),
                config.getInt("websocket.max-depth",
                        WebSocketProperties.DEFAULT_MAX_DEPTH),
                config.get("websocket.allowed-origins",
                        WebSocketProperties.DEFAULT_ALLOWED_ORIGINS));

        OrderBookSnapshotCache cache = new OrderBookSnapshotCache();
        RecentTradeCache tradeCache = new RecentTradeCache();
        KlineSnapshotCache klineCache = new KlineSnapshotCache(klineConfig.intervals());
        int[] tradeStreamIds = new int[settings.orderSlotCount()];
        for (int slot = 0; slot < tradeStreamIds.length; slot++) {
            tradeStreamIds[slot] = settings.orderTradeStream(slot);
        }
        Aeron aeron = AeronSupport.connect(settings.aeronDir());
        OrderBookSnapshotConsumer consumer = null;
        TradeStreamConsumer tradeConsumer = null;
        KlineSnapshotConsumer klineConsumer = null;
        OrderNotificationConsumer notificationConsumer = null;
        OrderBookWebSocketServer server = null;
        MetricsHttpServer metrics = null;
        try {
            consumer = new OrderBookSnapshotConsumer(
                    aeron,
                    settings.channel(),
                    settings.orderBookStream(),
                    (slot, position, snapshot) -> cache.update(snapshot));
            consumer.start();
            tradeConsumer = new TradeStreamConsumer(
                    aeron, settings.channel(), tradeStreamIds, tradeCache);
            tradeConsumer.start();
            klineConsumer = new KlineSnapshotConsumer(
                    aeron, settings.channel(), settings.klineStream(), klineCache);
            klineConsumer.start();
            // 预热最近成交（后台线程；QuestDB 未启用/不可用不影响服务启动）。
            TradeCacheWarmup.warmAsync(tradeCache, HistorySupport.config(), LOG);
            server = new OrderBookWebSocketServer(
                    properties, symbols, cache, tradeCache, klineCache);
            OrderBookWebSocketServer notificationTarget = server;
            notificationConsumer = new OrderNotificationConsumer(
                    aeron,
                    settings.channel(),
                    settings.orderNotifyStream(),
                    notificationTarget::onOrderNotification,
                    userId -> notificationTarget.registry().hasOrderSubscriber(userId));
            notificationConsumer.start();
            int boundPort = server.start();
            final OrderBookSnapshotCache finalCache = cache;
            final RecentTradeCache finalTradeCache = tradeCache;
            final KlineSnapshotCache finalKlineCache = klineCache;
            final OrderBookSnapshotConsumer startedConsumer = consumer;
            final TradeStreamConsumer startedTradeConsumer = tradeConsumer;
            final KlineSnapshotConsumer startedKlineConsumer = klineConsumer;
            final OrderNotificationConsumer startedNotificationConsumer = notificationConsumer;
            final OrderBookWebSocketServer startedServer = server;
            metrics = MetricsHttpServer.start(
                    config.getInt("metrics.port", DEFAULT_METRICS_PORT),
                    Map.of("/websocket", () -> statusJson(
                            settings, startedServer, startedConsumer, startedTradeConsumer,
                            startedKlineConsumer, startedNotificationConsumer,
                            finalCache, finalTradeCache, finalKlineCache)));
            LOG.log(Level.INFO,
                    "websocket service listening: port={0} path={1} pushIntervalMs={2} "
                            + "defaultDepth={3} maxDepth={4} orderBookStream={5} "
                            + "klineStream={6} orderNotifyStream={7} tradeStreams={8}~{9} "
                            + "snapshots={10} metricsPort={11}",
                    Integer.toString(boundPort),
                    properties.path(),
                    Integer.toString(properties.pushIntervalMs()),
                    Integer.toString(properties.defaultDepth()),
                    Integer.toString(properties.maxDepth()),
                    Integer.toString(settings.orderBookStream()),
                    Integer.toString(settings.klineStream()),
                    Integer.toString(settings.orderNotifyStream()),
                    Integer.toString(tradeStreamIds[0]),
                    Integer.toString(tradeStreamIds[tradeStreamIds.length - 1]),
                    Integer.toString(symbols.size()),
                    Integer.toString(metrics.port()));
        } catch (RuntimeException | InterruptedException e) {
            closeQuietly(metrics, "metrics");
            closeQuietly(server, "websocket-server");
            closeQuietly(notificationConsumer, "order-notification-consumer");
            closeQuietly(klineConsumer, "kline-snapshot-consumer");
            closeQuietly(tradeConsumer, "trade-stream-consumer");
            closeQuietly(consumer, "orderbook-snapshot-consumer");
            closeQuietly(aeron, "aeron");
            throw e;
        }
        final OrderBookWebSocketServer finalServer = server;
        final OrderBookSnapshotConsumer finalConsumer = consumer;
        final TradeStreamConsumer finalTradeConsumer = tradeConsumer;
        final KlineSnapshotConsumer finalKlineConsumer = klineConsumer;
        final OrderNotificationConsumer finalNotificationConsumer = notificationConsumer;
        final MetricsHttpServer finalMetrics = metrics;
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            closeQuietly(finalMetrics, "metrics");
            closeQuietly(finalServer, "websocket-server");
            closeQuietly(finalNotificationConsumer, "order-notification-consumer");
            closeQuietly(finalKlineConsumer, "kline-snapshot-consumer");
            closeQuietly(finalTradeConsumer, "trade-stream-consumer");
            closeQuietly(finalConsumer, "orderbook-snapshot-consumer");
            closeQuietly(aeron, "aeron");
        }, "websocket-shutdown"));
        new CountDownLatch(1).await();
    }

    private static String statusJson(
            AeronSettings settings,
            OrderBookWebSocketServer server,
            OrderBookSnapshotConsumer consumer,
            TradeStreamConsumer tradeConsumer,
            KlineSnapshotConsumer klineConsumer,
            OrderNotificationConsumer notificationConsumer,
            OrderBookSnapshotCache cache,
            RecentTradeCache tradeCache,
            KlineSnapshotCache klineCache) {
        return new StringBuilder(512)
                .append("{\"service\":\"websocket\"")
                .append(",\"port\":").append(server.port())
                .append(",\"path\":\"").append(server.path()).append('"')
                .append(",\"pushIntervalMs\":").append(server.pushService().intervalMs())
                .append(",\"pushRounds\":").append(server.pushService().pushRounds())
                .append(",\"framesSent\":").append(server.pushService().framesSent())
                .append(",\"connections\":").append(server.registry().connectionCount())
                .append(",\"subscribers\":").append(server.registry().subscriberCount())
                .append(",\"orderSubscribers\":")
                .append(server.registry().orderSubscriberCount())
                .append(",\"cachedSnapshots\":").append(cache.size())
                .append(",\"cachedTrades\":").append(tradeCache.size())
                .append(",\"cachedKlines\":").append(klineCache.size())
                .append(",\"orderBookStream\":").append(settings.orderBookStream())
                .append(",\"klineStream\":").append(settings.klineStream())
                .append(",\"orderNotifyStream\":").append(settings.orderNotifyStream())
                .append(",\"consumer\":").append(consumer.statusJson())
                .append(",\"tradeConsumer\":").append(tradeConsumer.statusJson())
                .append(",\"klineConsumer\":").append(klineConsumer.statusJson())
                .append(",\"notificationConsumer\":")
                .append(notificationConsumer.statusJson())
                .append(",\"orderNotifications\":")
                .append(server.orderNotificationPushService().statusJson())
                .append('}')
                .toString();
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
