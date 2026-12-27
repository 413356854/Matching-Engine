package com.exchange.bootstrap.launcher;

import com.exchange.bootstrap.config.MarketRegistry;
import com.exchange.bootstrap.config.ServiceConfig;
import com.exchange.bootstrap.history.HistorySupport;
import com.exchange.bootstrap.metrics.MetricsHttpServer;
import com.exchange.bootstrap.service.AeronOrderServer;
import com.exchange.bootstrap.service.AeronSettings;
import com.exchange.bootstrap.service.HttpBackupAdminClient;
import com.exchange.bootstrap.service.OrderQueryServer;
import com.exchange.bootstrap.service.WalRestartStartup;
import com.exchange.common.ServiceMode;
import com.exchange.common.backup.BackupModule;
import com.exchange.common.history.HistorySink;
import com.exchange.order.backup.OrderBackupReplayer;
import com.exchange.order.entrust.OrderService;
import com.exchange.order.slot.OrderSlotGrouping;
import com.exchange.transport.aeron.AeronSupport;
import com.exchange.wal.metrics.AeronStreamQueueMetrics;
import com.exchange.wal.metrics.QueueMetrics;
import com.exchange.wal.metrics.QueueMetricsRegistry;
import io.aeron.Aeron;
import java.lang.System.Logger;
import java.lang.System.Logger.Level;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;

/**
 * Order 服务：N 个 Order Slot 并行（每个 Slot 固定的 insert/update 两条执行线程，各自
 * 轮询自己的入口队列），冻结/结算全部通过 Aeron 队列异步交互（设计文档 §4）。
 */
public final class OrderMain {

    private static final Logger LOG = System.getLogger(OrderMain.class.getName());

    private OrderMain() {
    }

    public static void main(String[] args) throws Exception {
        ServiceConfig config = ServiceConfig.load("order");
        ServiceMode mode = config.runtimeMode("order");
        AeronSettings settings = AeronSettings.from(config);
        MarketRegistry market = MarketRegistry.load();
        Map<Integer, OrderService.EngineSpec> engines = new LinkedHashMap<>();
        for (int symbolId : market.symbolIds()) {
            engines.put(symbolId, new OrderService.EngineSpec(
                    config.getInt("order.engine.order-capacity", 65536),
                    config.getInt("order.engine.level-capacity", 65536),
                    market.baseAccountId(symbolId),
                    market.quoteAccountId(symbolId)));
        }
        if (mode.isBackup()) {
            runBackup(config, settings, engines);
            return;
        }
        Aeron aeron = AeronSupport.connect(settings.aeronDir());
        HistorySink history = HistorySupport.create();
        int orderBookDepth = config.getInt(
                "orderbook.depth", AeronOrderServer.DEFAULT_ORDER_BOOK_DEPTH);
        AeronOrderServer server = AeronOrderServer.create(
                aeron, settings, engines, history, orderBookDepth);
        try {
            HttpBackupAdminClient backupAdmin = new HttpBackupAdminClient(
                    config.get("backup.admin-url", "http://127.0.0.1:8081"),
                    config.getInt("backup.admin-timeout-ms", 5000));
            if (!WalRestartStartup.awaitBackupAdmin(
                    backupAdmin,
                    BackupModule.ORDER,
                    config.getInt("backup.admin-wait-ms", 30_000))) {
                throw new IllegalStateException(
                        "admin backup interface is not ready for order startup recovery");
            }
            WalRestartStartup.recoverOrder(
                    aeron,
                    settings.channel(),
                    Path.of(config.get("wal.dir", "./data/wal")),
                    backupAdmin,
                    server,
                    config.getInt("wal.restart-query-timeout-ms", 15_000));
            server.startAgents();
        } catch (RuntimeException | Error e) {
            server.close();
            history.close();
            aeron.close();
            throw e;
        }
        OrderQueryServer queryServer = OrderQueryServer.start(
                aeron,
                settings.channel(),
                config.getInt("order.query-stream", 1_500),
                config.getInt("order.query-reply-stream", 1_501),
                server);
        for (int slot = 0; slot < server.slotCount(); slot++) {
            final int orderSlot = slot;
            QueueMetricsRegistry.register(QueueMetrics.of(
                    "order-slot-" + slot + "-freeze-pending",
                    () -> server.pendingFreezeCount(orderSlot),
                    () -> -1));
            QueueMetricsRegistry.register(QueueMetrics.of(
                    "order-slot-" + slot + "-consumed-records",
                    () -> server.handledCount(orderSlot),
                    () -> -1));
        }
        List<AeronStreamQueueMetrics.StreamQueue> aeronStreams = new ArrayList<>();
        for (int slot = 0; slot < server.slotCount(); slot++) {
            aeronStreams.add(new AeronStreamQueueMetrics.StreamQueue(
                    "order-insert-slot-" + slot + "-aeron",
                    settings.orderInsertStream(slot)));
            aeronStreams.add(new AeronStreamQueueMetrics.StreamQueue(
                    "order-update-slot-" + slot + "-aeron",
                    settings.orderUpdateStream(slot)));
            aeronStreams.add(new AeronStreamQueueMetrics.StreamQueue(
                    "order-slot-" + slot + "-history-aeron",
                    settings.orderHistoryStream(slot)));
            aeronStreams.add(new AeronStreamQueueMetrics.StreamQueue(
                    "order-slot-" + slot + "-trade-aeron",
                    settings.orderTradeStream(slot)));
        }
        aeronStreams.add(new AeronStreamQueueMetrics.StreamQueue(
                "marketdata-tick-aeron", settings.marketDataStream()));
        aeronStreams.add(new AeronStreamQueueMetrics.StreamQueue(
                "orderbook-snapshot-aeron", settings.orderBookStream()));
        aeronStreams.add(new AeronStreamQueueMetrics.StreamQueue(
                "order-notification-aeron", settings.orderNotifyStream()));
        AeronStreamQueueMetrics aeronQueues =
                new AeronStreamQueueMetrics(aeron, aeronStreams);
        MetricsHttpServer metrics = MetricsHttpServer.start(
                config.getInt("metrics.port", 9102),
                Map.of(
                        "/order-lanes", server::laneTimingJson,
                        "/flow-stats", server::flowTimingJson));
        AeronStreamQueueMetrics finalAeronQueues = aeronQueues;
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            metrics.close();
            finalAeronQueues.close();
            queryServer.close();
            server.close();
            aeron.close();
            history.close();
        }));
        LOG.log(Level.INFO, "order service listening: dir={0} channel={1} orderSlots={2} "
                        + "insertStreams={3}~{4} updateStreams={5}~{6} orderSubmitWalStream={7} "
                        + "orderFreezeAckWalStream={8} accountSlots={9} "
                        + "accountFreezeWalStream={10} accountSettleWalStream={11} "
                        + "orderHistoryStreams={12}~{13} assignments={14} history={15} "
                        + "orderTradeStreams={16}~{17} marketDataStream={18} orderBookStream={19}"
                        + " orderBookDepth={20} orderNotifyStream={21}",
                settings.aeronDir(), settings.channel(),
                Integer.toString(settings.orderSlotCount()),
                Integer.toString(settings.orderInsertStream(0)),
                Integer.toString(settings.orderInsertStream(settings.orderSlotCount() - 1)),
                Integer.toString(settings.orderUpdateStream(0)),
                Integer.toString(settings.orderUpdateStream(settings.orderSlotCount() - 1)),
                Integer.toString(settings.orderSubmitWalStream()),
                Integer.toString(settings.orderFreezeAckWalStream()),
                Integer.toString(settings.accountSlotCount()),
                Integer.toString(settings.accountFreezeWalStream()),
                Integer.toString(settings.accountSettleWalStream()),
                Integer.toString(settings.orderHistoryStream(0)),
                Integer.toString(settings.orderHistoryStream(settings.orderSlotCount() - 1)),
                assignments(engines, settings.orderSlotCount()),
                history.enabled(),
                Integer.toString(settings.orderTradeStream(0)),
                Integer.toString(settings.orderTradeStream(settings.orderSlotCount() - 1)),
                Integer.toString(settings.marketDataStream()),
                Integer.toString(settings.orderBookStream()),
                Integer.toString(orderBookDepth),
                Integer.toString(settings.orderNotifyStream()));
        new CountDownLatch(1).await();
    }

    /**
     * 备份模式：不连接 Aeron、不消费/产出 Aeron 消息；通过 admin 备份接口恢复历史内存记录，
     * 并从 WAL 目录加载已滚动的完整 WAL 文件回放执行，把内存记录写成备份目录下的明文 JSON
     * 文件后调度 admin 保存备份文件路径。
     */
    private static void runBackup(
            ServiceConfig config,
            AeronSettings settings,
            Map<Integer, OrderService.EngineSpec> engines) throws InterruptedException {
        Path walDir = Path.of(config.get("backup.wal-dir",
                config.get("wal.dir", "./data/wal")));
        Path backupDir = Path.of(config.get("backup.dir", "./data/backup"));
        long pollIntervalNanos =
                Math.max(0L, (long) config.getInt("backup.poll-interval-ms", 20))
                        * 1_000_000L;
        HttpBackupAdminClient backupAdmin = new HttpBackupAdminClient(
                config.get("backup.admin-url", "http://127.0.0.1:8081"),
                config.getInt("backup.admin-timeout-ms", 5000));
        OrderBackupReplayer replayer = new OrderBackupReplayer(
                walDir, settings.orderSlotCount(), engines,
                backupAdmin, backupDir, pollIntervalNanos);
        boolean follow = config.getBoolean("backup.follow", true);
        waitForAdminRestore(config, replayer::restoreFromBackup, "order");
        long replayed = replayer.replayAvailable();
        if (follow) {
            replayer.startFollowing();
        }
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            replayer.close();
        }, "order-backup-shutdown"));
        LOG.log(Level.INFO, "order service listening in BACKUP mode: walDir={0} backupDir={1} "
                        + "orderSlots={2} replayedRecords={3} restoredRecords={4} "
                        + "savedRecords={5} follow={6} assignments={7}",
                walDir.toAbsolutePath(), backupDir.toAbsolutePath(),
                Integer.toString(settings.orderSlotCount()),
                Long.toString(replayed),
                Long.toString(sumRestored(replayer)),
                Long.toString(sumSaved(replayer)),
                Boolean.toString(follow),
                assignments(engines, settings.orderSlotCount()));
        new CountDownLatch(1).await();
    }

    private static void waitForAdminRestore(
            ServiceConfig config, Runnable restore, String service)
            throws InterruptedException {
        long waitMs = Math.max(0L, config.getInt("backup.admin-wait-ms", 30_000));
        long deadline = System.nanoTime() + waitMs * 1_000_000L;
        while (true) {
            try {
                restore.run();
                return;
            } catch (IllegalStateException e) {
                if (waitMs == 0L || System.nanoTime() >= deadline) {
                    throw e;
                }
                LOG.log(Level.WARNING,
                        service + " backup waiting for admin backup interface: {0}", e.getMessage());
                Thread.sleep(500L);
            }
        }
    }

    private static long sumRestored(OrderBackupReplayer replayer) {
        long total = 0L;
        for (int slot = 0; slot < replayer.slotCount(); slot++) {
            total += replayer.restoredRecords(slot);
        }
        return total;
    }

    private static long sumSaved(OrderBackupReplayer replayer) {
        long total = 0L;
        for (int slot = 0; slot < replayer.slotCount(); slot++) {
            total += replayer.savedRecords(slot);
        }
        return total;
    }

    private static Map<Integer, String> assignments(
            Map<Integer, OrderService.EngineSpec> engines, int slotCount) {
        Map<Integer, String> result = new LinkedHashMap<>();
        java.util.List<Map<Integer, OrderService.EngineSpec>> grouped =
                OrderSlotGrouping.groupBySlot(engines, slotCount);
        for (int slot = 0; slot < grouped.size(); slot++) {
            result.put(slot, grouped.get(slot).keySet().toString());
        }
        return result;
    }
}
