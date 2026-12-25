package com.exchange.bootstrap.launcher;

import com.exchange.account.FundsFlowSink;
import com.exchange.account.backup.AccountBackupReplayer;
import com.exchange.account.partition.AccountPartitions;
import com.exchange.bootstrap.config.MarketRegistry;
import com.exchange.bootstrap.config.ServiceConfig;
import com.exchange.bootstrap.metrics.MetricsHttpServer;
import com.exchange.bootstrap.service.AccountBalancesHttpHandler;
import com.exchange.bootstrap.service.AeronAccountServer;
import com.exchange.bootstrap.service.AeronFundsFlowSink;
import com.exchange.bootstrap.service.AeronSettings;
import com.exchange.bootstrap.service.HttpBackupAdminClient;
import com.exchange.bootstrap.service.WalRestartStartup;
import com.exchange.common.ServiceMode;
import com.exchange.common.backup.BackupModule;
import com.exchange.transport.aeron.AeronSupport;
import com.exchange.wal.metrics.AeronStreamQueueMetrics;
import com.exchange.wal.metrics.QueueMetrics;
import com.exchange.wal.metrics.QueueMetricsRegistry;
import io.aeron.Aeron;
import io.aeron.Publication;
import java.lang.System.Logger;
import java.lang.System.Logger.Level;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;

/**
 * Account 服务：N 个 Account Slot 并行（每个 Slot 一个 Account Worker 线程 + 一条 Aeron 请求流），
 * 账户按 {@code userId mod slotCount} 分片，冻结/结算/充值都只落到所属 Slot。
 *
 * <p>资金流水由各 Account Slot 在入站 WAL 信封批次边界封装为 {@code FundsFlowBatchCodec}
 * 批次，发往共享的 {@code account-funds-flow-aeron}（默认 Stream 1600）；history 服务经
 * Archive 录制回放后写入 QuestDB {@code mf_funds_flow}，并按批次更新
 * {@code aeron_checkpoint}。Account 进程不直接写任何数据库。</p>
 */
public final class AccountMain {

    private static final Logger LOG = System.getLogger(AccountMain.class.getName());

    private AccountMain() {
    }

    public static void main(String[] args) throws Exception {
        ServiceConfig config = ServiceConfig.load("account");
        ServiceMode mode = config.runtimeMode("account");
        AeronSettings settings = AeronSettings.from(config);
        MarketRegistry market = MarketRegistry.load();
        int slotCount = settings.accountSlotCount();
        if (mode.isBackup()) {
            runBackup(config, settings, market);
            return;
        }
        Aeron aeron = AeronSupport.connect(settings.aeronDir());
        Publication fundsFlowPublication = aeron.addPublication(
                settings.channel(), settings.accountFundsStream());
        AeronFundsFlowSink[] fundsFlowSinks = new AeronFundsFlowSink[slotCount];
        for (int slot = 0; slot < slotCount; slot++) {
            fundsFlowSinks[slot] = new AeronFundsFlowSink(fundsFlowPublication, slot);
        }
        AccountPartitions partitions = new AccountPartitions(
                slotCount,
                market.accountCount(),
                slot -> fundsFlowSinks[slot]);
        if (config.getBoolean("account.demo-seed", true)) {
            // 演示账户：101 买方（USDT）、202 BTC 卖方、303 ETH 卖方
            partitions.deposit(101L, market.accountId("USDT"), 1_000_000L);
            partitions.deposit(202L, market.accountId("BTC"), 100L);
            partitions.deposit(303L, market.accountId("ETH"), 1_000L);
        }
        AeronAccountServer server = AeronAccountServer.create(
                aeron, settings, partitions, market);
        try {
            HttpBackupAdminClient backupAdmin = new HttpBackupAdminClient(
                    config.get("backup.admin-url", "http://127.0.0.1:8081"),
                    config.getInt("backup.admin-timeout-ms", 5000));
            if (!WalRestartStartup.awaitBackupAdmin(
                    backupAdmin,
                    BackupModule.ACCOUNT,
                    config.getInt("backup.admin-wait-ms", 30_000))) {
                throw new IllegalStateException(
                        "admin backup interface is not ready for account startup recovery");
            }
            WalRestartStartup.recoverAccount(
                    aeron,
                    settings.channel(),
                    Path.of(config.get("wal.dir", "./data/wal")),
                    backupAdmin,
                    server,
                    config.getInt("wal.restart-query-timeout-ms", 15_000));
            server.startAgents();
        } catch (RuntimeException | Error e) {
            server.close();
            for (AeronFundsFlowSink sink : fundsFlowSinks) {
                sink.close();
            }
            fundsFlowPublication.close();
            aeron.close();
            throw e;
        }
        for (int slot = 0; slot < server.slotCount(); slot++) {
            final int accountSlot = slot;
            QueueMetricsRegistry.register(QueueMetrics.of(
                    "account-slot-" + slot + "-consumed-records",
                    () -> server.handledCount(accountSlot),
                    () -> -1));
        }
        List<AeronStreamQueueMetrics.StreamQueue> aeronStreams = new ArrayList<>();
        for (int slot = 0; slot < slotCount; slot++) {
            aeronStreams.add(new AeronStreamQueueMetrics.StreamQueue(
                    "account-slot-" + slot + "-aeron", settings.accountRequestStream(slot)));
        }
        aeronStreams.add(new AeronStreamQueueMetrics.StreamQueue(
                "account-funds-flow-aeron", settings.accountFundsStream()));
        AeronStreamQueueMetrics aeronQueues =
                new AeronStreamQueueMetrics(aeron, aeronStreams);
        MetricsHttpServer metrics = MetricsHttpServer.start(
                config.getInt("metrics.port", 9103),
                Map.of("/flow-stats", server::flowTimingJson),
                Map.of("/api/account/balances",
                        new AccountBalancesHttpHandler(partitions, market)));
        AeronStreamQueueMetrics finalAeronQueues = aeronQueues;
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            metrics.close();
            finalAeronQueues.close();
            for (AeronFundsFlowSink sink : fundsFlowSinks) {
                sink.close();
            }
            server.close();
            fundsFlowPublication.close();
            aeron.close();
        }));
        LOG.log(Level.INFO, "account service listening: dir={0} channel={1} accountSlots={2} "
                        + "accountStreams={3}~{4} accountFreezeWalStream={5} "
                        + "accountSettleWalStream={6} orderFreezeAckWalStream={7} "
                        + "accountFundsStream={8} symbols={9}",
                settings.aeronDir(), settings.channel(),
                Integer.toString(slotCount),
                Integer.toString(settings.accountRequestStream(0)),
                Integer.toString(settings.accountRequestStream(slotCount - 1)),
                Integer.toString(settings.accountFreezeWalStream()),
                Integer.toString(settings.accountSettleWalStream()),
                Integer.toString(settings.orderFreezeAckWalStream()),
                Integer.toString(settings.accountFundsStream()),
                market.symbols());
        new CountDownLatch(1).await();
    }

    /**
     * 备份模式：不连接 Aeron、不消费/产出 Aeron 消息；通过 admin 备份接口恢复历史内存记录，
     * 并从 WAL 目录加载已滚动的完整 WAL 文件回放执行，把余额记录写成备份目录下的明文 JSON
     * 文件后调度 admin 保存备份文件路径。
     */
    private static void runBackup(
            ServiceConfig config,
            AeronSettings settings,
            MarketRegistry market) throws InterruptedException {
        int slotCount = settings.accountSlotCount();
        Path walDir = Path.of(config.get("backup.wal-dir",
                config.get("wal.dir", "./data/wal")));
        Path backupDir = Path.of(config.get("backup.dir", "./data/backup"));
        long pollIntervalNanos =
                Math.max(0L, (long) config.getInt("backup.poll-interval-ms", 20))
                        * 1_000_000L;
        AccountPartitions partitions = new AccountPartitions(
                slotCount, market.accountCount(), slot -> FundsFlowSink.NOOP);
        if (config.getBoolean("account.demo-seed", true)) {
            // 与生产模式一致的初始演示账户状态（演示充值本身不写入 WAL）。
            partitions.deposit(101L, market.accountId("USDT"), 1_000_000L);
            partitions.deposit(202L, market.accountId("BTC"), 100L);
            partitions.deposit(303L, market.accountId("ETH"), 1_000L);
        }
        HttpBackupAdminClient backupAdmin = new HttpBackupAdminClient(
                config.get("backup.admin-url", "http://127.0.0.1:8081"),
                config.getInt("backup.admin-timeout-ms", 5000));
        AccountBackupReplayer replayer = new AccountBackupReplayer(
                walDir, partitions, backupAdmin, backupDir, pollIntervalNanos);
        boolean follow = config.getBoolean("backup.follow", true);
        waitForAdminRestore(config, replayer::restoreFromBackup, "account");
        long replayed = replayer.replayAvailable();
        if (follow) {
            replayer.startFollowing();
        }
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            replayer.close();
        }, "account-backup-shutdown"));
        LOG.log(Level.INFO, "account service listening in BACKUP mode: walDir={0} "
                        + "backupDir={1} accountSlots={2} accountCount={3} replayedRecords={4} "
                        + "restoredRecords={5} savedRecords={6} follow={7} symbols={8}",
                walDir.toAbsolutePath(), backupDir.toAbsolutePath(),
                Integer.toString(slotCount),
                Integer.toString(market.accountCount()), Long.toString(replayed),
                Long.toString(sumRestored(replayer)),
                Long.toString(sumSaved(replayer)),
                Boolean.toString(follow), market.symbols());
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

    private static long sumRestored(AccountBackupReplayer replayer) {
        long total = 0L;
        for (int slot = 0; slot < replayer.slotCount(); slot++) {
            total += replayer.restoredRecords(slot);
        }
        return total;
    }

    private static long sumSaved(AccountBackupReplayer replayer) {
        long total = 0L;
        for (int slot = 0; slot < replayer.slotCount(); slot++) {
            total += replayer.savedRecords(slot);
        }
        return total;
    }
}
