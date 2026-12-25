package com.exchange.bootstrap.launcher;

import com.exchange.bootstrap.config.LoadTestConfig;
import com.exchange.bootstrap.config.ServiceConfig;
import com.exchange.bootstrap.history.HistorySupport;
import com.exchange.bootstrap.metrics.MetricsHttpServer;
import com.exchange.bootstrap.service.AeronSettings;
import com.exchange.history.ArchiveReplayConsumer;
import com.exchange.history.FundsFlowConsumer;
import com.exchange.history.FundsFlowWriter;
import com.exchange.history.HistoryArchive;
import com.exchange.history.HistoryFundsFlowHttpHandler;
import com.exchange.history.HistoryFundsFlowQuery;
import com.exchange.history.HistoryFundsFlowQueryService;
import com.exchange.history.HistoryArchiveConfig;
import com.exchange.history.HistoryOrderHttpHandler;
import com.exchange.history.HistoryOrderQuery;
import com.exchange.history.HistoryOrderQueryService;
import com.exchange.history.HistorySchema;
import com.exchange.history.HistoryTradeHttpHandler;
import com.exchange.history.HistoryTradeQuery;
import com.exchange.history.HistoryTradeQueryService;
import com.exchange.history.OrderHistoryConsumer;
import com.exchange.history.OrderHistoryWriter;
import com.exchange.history.QuestDbAeronCheckpointStore;
import com.exchange.history.QuestDbConfig;
import com.exchange.history.QuestDbFundsFlowWriter;
import com.exchange.history.QuestDbOrderHistoryWriter;
import com.exchange.history.QuestDbTradeHistoryWriter;
import com.exchange.history.TradeHistoryConsumer;
import com.exchange.history.TradeHistoryWriter;
import com.exchange.transport.aeron.AeronSupport;
import com.sun.net.httpserver.HttpHandler;
import io.aeron.Aeron;
import java.lang.System.Logger;
import java.lang.System.Logger.Level;
import java.util.Map;
import java.util.concurrent.CountDownLatch;

/**
 * History 服务：保存每个 Order Slot 的 {@code order-slot-N-history-aeron} 委托终态历史、
 * {@code order-slot-N-trade-aeron} 撮合成交历史，以及 Account 的
 * {@code account-funds-flow-aeron} 账户资金流水。
 *
 * <p>写 QuestDB 模式（{@code history.enabled=true} 且非主链压测）：在 history 进程内启动
 * Aeron Archive，把三条历史流录制到 {@code history.archive.dir}；再由
 * {@link ArchiveReplayConsumer} 按 QuestDB {@code aeron_checkpoint} 表的位点回放录制内容，
 * 写入 {@code order_history} / {@code mf_trade} / {@code mf_funds_flow}，每批写成功后
 * 更新对应 Stream 的 checkpoint。QuestDB 慢不会反压 Order/Account 的消息生产。</p>
 *
 * <p>只排空模式（压测 {@code loadtest.mainchain.enabled=true} 或 {@code history.enabled=false}）：
 * 仍直接订阅三条历史流排空，防止 Order/Account 槽位背压；但不写 QuestDB。</p>
 */
public final class HistoryMain {

    private static final Logger LOG = System.getLogger(HistoryMain.class.getName());
    private static final int DEFAULT_METRICS_PORT = 9106;

    private HistoryMain() {
    }

    public static void main(String[] args) throws Exception {
        ServiceConfig historyConfig = ServiceConfig.load("history");
        AeronSettings settings = AeronSettings.from(ServiceConfig.load("order"));
        QuestDbConfig questDb = HistorySupport.config();
        LoadTestConfig loadTest = LoadTestConfig.load();
        boolean writeQuestDb = questDb.enabled() && !loadTest.mainchainEnabled();
        OrderHistoryWriter writer;
        TradeHistoryWriter tradeWriter;
        FundsFlowWriter fundsFlowWriter;
        if (writeQuestDb) {
            if (questDb.initSchema()) {
                try {
                    HistorySchema.ensure(questDb);
                } catch (RuntimeException e) {
                    LOG.log(Level.WARNING,
                            "history schema ensure failed; consumer will keep running: {0}",
                            e.getMessage());
                }
            }
            writer = new QuestDbOrderHistoryWriter(questDb);
            tradeWriter = new QuestDbTradeHistoryWriter(questDb);
            fundsFlowWriter = new QuestDbFundsFlowWriter(questDb);
        } else {
            writer = OrderHistoryWriter.NOOP;
            tradeWriter = TradeHistoryWriter.NOOP;
            fundsFlowWriter = FundsFlowWriter.NOOP;
        }

        Aeron aeron = AeronSupport.connect(settings.aeronDir());
        int slotCount = settings.orderSlotCount();
        int[] historyStreamIds = new int[slotCount];
        int[] tradeStreamIds = new int[slotCount];
        for (int slot = 0; slot < slotCount; slot++) {
            historyStreamIds[slot] = settings.orderHistoryStream(slot);
            tradeStreamIds[slot] = settings.orderTradeStream(slot);
        }
        int metricsPort = historyConfig.getInt("metrics.port", DEFAULT_METRICS_PORT);
        HistoryOrderQueryService orderQueryService = new HistoryOrderQueryService(questDb);
        HistoryTradeQueryService tradeQueryService = new HistoryTradeQueryService(questDb);
        HistoryFundsFlowQueryService fundsFlowQueryService =
                new HistoryFundsFlowQueryService(questDb);
        Map<String, HttpHandler> queryEndpoints = Map.of(
                "/api/history/orders/user",
                new HistoryOrderHttpHandler(orderQueryService, HistoryOrderQuery.Scope.USER),
                "/api/history/orders/admin",
                new HistoryOrderHttpHandler(orderQueryService, HistoryOrderQuery.Scope.ADMIN),
                "/api/history/trades/user",
                new HistoryTradeHttpHandler(tradeQueryService, HistoryTradeQuery.Scope.USER),
                "/api/history/trades/admin",
                new HistoryTradeHttpHandler(tradeQueryService, HistoryTradeQuery.Scope.ADMIN),
                "/api/history/funds-flow/user",
                new HistoryFundsFlowHttpHandler(
                        fundsFlowQueryService, HistoryFundsFlowQuery.Scope.USER),
                "/api/history/funds-flow/admin",
                new HistoryFundsFlowHttpHandler(
                        fundsFlowQueryService, HistoryFundsFlowQuery.Scope.ADMIN));
        if (writeQuestDb) {
            runArchiveReplayMode(
                    settings, questDb, historyStreamIds, tradeStreamIds,
                    writer, tradeWriter, fundsFlowWriter, aeron, metricsPort, queryEndpoints);
        } else {
            runDrainOnlyMode(
                    settings, questDb, historyStreamIds, tradeStreamIds,
                    writer, tradeWriter, fundsFlowWriter, aeron, metricsPort,
                    loadTest.mainchainEnabled(), queryEndpoints);
        }
        new CountDownLatch(1).await();
    }

    private static void runArchiveReplayMode(
            AeronSettings settings,
            QuestDbConfig questDb,
            int[] historyStreamIds,
            int[] tradeStreamIds,
            OrderHistoryWriter writer,
            TradeHistoryWriter tradeWriter,
            FundsFlowWriter fundsFlowWriter,
            Aeron aeron,
            int metricsPort,
            Map<String, HttpHandler> queryEndpoints) {
        HistoryArchiveConfig archiveConfig = HistorySupport.archiveConfig();
        QuestDbAeronCheckpointStore checkpointStore = new QuestDbAeronCheckpointStore(questDb);
        HistoryArchive archive = null;
        ArchiveReplayConsumer replay = null;
        MetricsHttpServer metrics = null;
        try {
            archive = HistoryArchive.launch(
                    settings.aeronDir(), archiveConfig, settings.channel(), aeron);
            replay = new ArchiveReplayConsumer(
                    aeron, archive, archiveConfig,
                    historyStreamIds, tradeStreamIds, settings.accountFundsStream(),
                    writer, tradeWriter, fundsFlowWriter, checkpointStore,
                    questDb.reconnectBackoffMs());
            replay.start();
            ArchiveReplayConsumer finalReplay = replay;
            metrics = MetricsHttpServer.start(metricsPort, Map.of(
                    "/order-history", finalReplay::orderHistoryStatusJson,
                    "/trade-history", finalReplay::tradeHistoryStatusJson,
                    "/funds-flow", finalReplay::fundsFlowStatusJson,
                    "/aeron-archive", finalReplay::statusJson), queryEndpoints);
        } catch (RuntimeException e) {
            closeQuietly(metrics, "metrics");
            closeQuietly(replay, "replay-consumer");
            closeQuietly(checkpointStore, "checkpoint-store");
            closeQuietly(archive, "aeron-archive");
            closeQuietly(writer, "order-history-writer");
            closeQuietly(tradeWriter, "trade-history-writer");
            closeQuietly(fundsFlowWriter, "funds-flow-writer");
            closeQuietly(aeron, "aeron");
            throw e;
        }
        MetricsHttpServer finalMetrics = metrics;
        ArchiveReplayConsumer finalReplay = replay;
        HistoryArchive finalArchive = archive;
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            closeQuietly(finalMetrics, "metrics");
            closeQuietly(finalReplay, "replay-consumer");
            closeQuietly(checkpointStore, "checkpoint-store");
            closeQuietly(finalArchive, "aeron-archive");
            closeQuietly(writer, "order-history-writer");
            closeQuietly(tradeWriter, "trade-history-writer");
            closeQuietly(fundsFlowWriter, "funds-flow-writer");
            closeQuietly(aeron, "aeron");
        }, "history-shutdown"));
        LOG.log(Level.INFO,
                "history service listening (aeron archive replay): dir={0} channel={1} slots={2} "
                        + "orderHistoryStreams={3}~{4} tradeStreams={5}~{6} fundsStream={7} "
                        + "archiveDir={8} archiveControl={9} replayChannel={10} "
                        + "replayOrderBase={11} replayTradeBase={12} replayFunds={13} ilp={14}:{15}",
                settings.aeronDir(), settings.channel(), Integer.toString(historyStreamIds.length),
                Integer.toString(historyStreamIds[0]),
                Integer.toString(historyStreamIds[historyStreamIds.length - 1]),
                Integer.toString(tradeStreamIds[0]),
                Integer.toString(tradeStreamIds[tradeStreamIds.length - 1]),
                Integer.toString(settings.accountFundsStream()),
                archiveConfig.archiveDir().toAbsolutePath(),
                archiveConfig.controlChannel(),
                archiveConfig.replayChannel(),
                Integer.toString(archiveConfig.orderReplayStreamBase()),
                Integer.toString(archiveConfig.tradeReplayStreamBase()),
                Integer.toString(archiveConfig.fundsReplayStreamBase()),
                questDb.host(), Integer.toString(questDb.ilpPort()));
    }

    private static void runDrainOnlyMode(
            AeronSettings settings,
            QuestDbConfig questDb,
            int[] historyStreamIds,
            int[] tradeStreamIds,
            OrderHistoryWriter writer,
            TradeHistoryWriter tradeWriter,
            FundsFlowWriter fundsFlowWriter,
            Aeron aeron,
            int metricsPort,
            boolean loadTestMainchain,
            Map<String, HttpHandler> queryEndpoints) {
        OrderHistoryConsumer consumer = new OrderHistoryConsumer(
                aeron, settings.channel(), historyStreamIds, writer);
        TradeHistoryConsumer tradeConsumer = new TradeHistoryConsumer(
                aeron, settings.channel(), tradeStreamIds, tradeWriter);
        FundsFlowConsumer fundsConsumer = new FundsFlowConsumer(
                aeron, settings.channel(), settings.accountFundsStream(), fundsFlowWriter);
        consumer.start();
        tradeConsumer.start();
        fundsConsumer.start();
        MetricsHttpServer metrics = MetricsHttpServer.start(
                metricsPort,
                Map.of("/order-history", consumer::statusJson,
                        "/trade-history", tradeConsumer::statusJson,
                        "/funds-flow", fundsConsumer::statusJson),
                queryEndpoints);
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            closeQuietly(metrics, "metrics");
            closeQuietly(consumer, "order-history-consumer");
            closeQuietly(tradeConsumer, "trade-history-consumer");
            closeQuietly(fundsConsumer, "funds-flow-consumer");
            closeQuietly(writer, "order-history-writer");
            closeQuietly(tradeWriter, "trade-history-writer");
            closeQuietly(fundsFlowWriter, "funds-flow-writer");
            closeQuietly(aeron, "aeron");
        }, "history-shutdown"));
        LOG.log(Level.INFO, "history service listening: dir={0} channel={1} slots={2} "
                        + "orderHistoryStreams={3}~{4} tradeStreams={5}~{6} fundsStream={7} "
                        + "questdbOrderHistoryInsert={8} loadTestMainchain={9} ilp={10}:{11}",
                settings.aeronDir(), settings.channel(), Integer.toString(historyStreamIds.length),
                Integer.toString(historyStreamIds[0]),
                Integer.toString(historyStreamIds[historyStreamIds.length - 1]),
                Integer.toString(tradeStreamIds[0]),
                Integer.toString(tradeStreamIds[tradeStreamIds.length - 1]),
                Integer.toString(settings.accountFundsStream()),
                Boolean.toString(false), Boolean.toString(loadTestMainchain),
                questDb.host(), Integer.toString(questDb.ilpPort()));
        LOG.log(Level.INFO,
                "history order-history/mf_trade/mf_funds_flow QuestDB insert disabled (consume-only): "
                        + "loadTestMainchain={0} history.enabled={1}",
                Boolean.toString(loadTestMainchain), Boolean.toString(questDb.enabled()));
    }

    private static void closeQuietly(AutoCloseable closeable, String name) {
        if (closeable == null) {
            return;
        }
        try {
            closeable.close();
        } catch (Exception e) {
            LOG.log(Level.WARNING, "close {0} failed: {1}", name, e.getMessage());
        }
    }
}
