package com.exchange.bootstrap;

import static org.assertj.core.api.Assertions.assertThat;

import com.exchange.account.backup.AccountBackupReplayer;
import com.exchange.account.partition.AccountPartitions;
import com.exchange.account.partition.AccountSlot;
import com.exchange.bootstrap.config.MarketRegistry;
import com.exchange.bootstrap.service.AeronAccountServer;
import com.exchange.bootstrap.service.AeronOrderHandler;
import com.exchange.bootstrap.service.AeronOrderServer;
import com.exchange.bootstrap.service.AeronSettings;
import com.exchange.common.api.OrderQueryResult;
import com.exchange.common.api.OrderRequest;
import com.exchange.common.api.OrderResult;
import com.exchange.common.backup.BackupModule;
import com.exchange.common.backup.InMemoryBackupAdminPort;
import com.exchange.common.history.HistorySink;
import com.exchange.common.market.OrderBookSnapshot;
import com.exchange.common.market.OrderStatus;
import com.exchange.common.market.Side;
import com.exchange.order.backup.OrderBackupReplayer;
import com.exchange.order.entrust.OrderService;
import com.exchange.transport.SlotStreamTopology;
import com.exchange.transport.aeron.AeronSupport;
import com.exchange.wal.MessageWalFiles;
import com.exchange.wal.MessageWalKind;
import com.exchange.wal.MessageWalWriter;
import com.exchange.wal.aeron.WalService;
import io.aeron.Aeron;
import io.aeron.Subscription;
import io.aeron.driver.MediaDriver;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * 生产链路（Aeron + WAL）产生的 order/account WAL 文件，由备份模式回放器重建出的
 * 委托/盘口与账户余额，必须与生产内存状态一致。
 */
class BackupReplayMatchesProductionTest {

    private static final int SYMBOL = 1; // BTC-USDT -> Order Slot 1 (1 mod 2)
    private static final int SLOT_COUNT = 2;
    private static final long SELLER = 202L;
    private static final long BUYER = 101L;
    private static final int BTC = 0;
    private static final int USDT = 1;

    @TempDir
    Path tempDir;

    @Test
    void backupReplayOfProductionWalMatchesLiveState() throws Exception {
        Path aeronDir = tempDir.resolve("aeron");
        Path walRoot = tempDir.resolve("wal");
        Files.createDirectories(aeronDir);
        MediaDriver driver = MediaDriver.launch(new MediaDriver.Context()
                .aeronDirectoryName(aeronDir.toAbsolutePath().toString())
                .dirDeleteOnStart(true)
                .dirDeleteOnShutdown(true)
                .warnIfDirectoryExists(false));
        MarketRegistry market = MarketRegistry.of(
                List.of("BTC", "USDT"), List.of("BTC-USDT"));
        AeronSettings settings = new AeronSettings(
                aeronDir, "aeron:ipc", SlotStreamTopology.defaults());
        AccountPartitions accounts =
                new AccountPartitions(SLOT_COUNT, market.accountCount());
        seedDemoBalances(accounts, market);

        Aeron aeron = null;
        AeronAccountServer accountServer = null;
        AeronOrderServer orderServer = null;
        WalService walService = null;
        AeronOrderHandler orderHandler = null;
        Subscription[] orderHistorySubscriptions = new Subscription[SLOT_COUNT];
        Subscription[] tradeHistorySubscriptions = new Subscription[SLOT_COUNT];
        Subscription marketDataSubscription = null;
        try {
            aeron = AeronSupport.connect(aeronDir);
            for (int slot = 0; slot < SLOT_COUNT; slot++) {
                orderHistorySubscriptions[slot] = aeron.addSubscription(
                        settings.channel(), settings.orderHistoryStream(slot));
                tradeHistorySubscriptions[slot] = aeron.addSubscription(
                        settings.channel(), settings.orderTradeStream(slot));
            }
            marketDataSubscription = aeron.addSubscription(
                    settings.channel(), settings.marketDataStream());

            accountServer = AeronAccountServer.start(aeron, settings, accounts, market);
            Map<Integer, OrderService.EngineSpec> engines = new LinkedHashMap<>();
            engines.put(SYMBOL, new OrderService.EngineSpec(
                    1_024, 1_024,
                    market.baseAccountId(SYMBOL), market.quoteAccountId(SYMBOL)));
            orderServer = AeronOrderServer.start(aeron, settings, engines, HistorySink.NOOP);
            final AeronOrderServer liveOrders = orderServer;
            // 每条 WAL 记录滚动一个文件，便于验证备份模式只加载非最新文件
            walService = WalService.start(
                    aeron, settings.channel(), settings.streams(), walRoot, 1);
            orderHandler = AeronOrderHandler.open(aeron, settings, 3_000L);
            final AeronOrderHandler gateway = orderHandler;

            // 卖 1 @100x5 挂单；买 2 @100x5 完全成交
            OrderResult sell1 = gateway.submit(new OrderRequest(
                    0L, SELLER, SYMBOL, Side.SELL.code(), (byte) 0, 100L, 5L, "s1", 1L));
            assertThat(sell1.accepted()).isTrue();
            assertThat(sell1.orderId()).isZero(); // Gateway 不再生成 orderId，由 WAL 分配
            TestAwait.until(
                    () -> active(liveOrders).total() == 1
                            && active(liveOrders).orders().get(0).status()
                                    == OrderStatus.NEW.code(),
                    5_000L, "sell1 resting");
            long sell1Id = active(liveOrders).orders().get(0).orderId();
            assertThat(sell1Id).isPositive();

            OrderResult buy2 = gateway.submit(new OrderRequest(
                    0L, BUYER, SYMBOL, Side.BUY.code(), (byte) 0, 100L, 5L, "b2", 2L));
            assertThat(buy2.accepted()).isTrue();
            assertThat(buy2.orderId()).isZero();
            TestAwait.until(
                    () -> active(liveOrders).total() == 0
                            && accounts.account(BUYER).available(BTC) == 5L
                            && accounts.account(SELLER).available(USDT) == 500L,
                    5_000L, "sell1/buy2 fully matched and settled");

            // 卖 3 @105x2 挂单后撤单
            OrderResult sell3 = gateway.submit(new OrderRequest(
                    0L, SELLER, SYMBOL, Side.SELL.code(), (byte) 0, 105L, 2L, "s3", 3L));
            assertThat(sell3.accepted()).isTrue();
            assertThat(sell3.orderId()).isZero();
            TestAwait.until(
                    () -> active(liveOrders).total() == 1
                            && active(liveOrders).orders().get(0).status()
                                    == OrderStatus.NEW.code(),
                    5_000L, "sell3 resting");
            long sell3Id = active(liveOrders).orders().get(0).orderId();
            assertThat(sell3Id).isGreaterThan(sell1Id);
            assertThat(gateway.cancel(sell3Id, SELLER, SYMBOL).accepted()).isTrue();
            TestAwait.until(() -> active(liveOrders).total() == 0, 5_000L, "sell3 canceled");

            // 留下两侧盘口：卖 4 @106x7、买 5 @99x1
            OrderResult sell4 = gateway.submit(new OrderRequest(
                    0L, SELLER, SYMBOL, Side.SELL.code(), (byte) 0, 106L, 7L, "s4", 4L));
            assertThat(sell4.accepted()).isTrue();
            OrderResult buy5 = gateway.submit(new OrderRequest(
                    0L, BUYER, SYMBOL, Side.BUY.code(), (byte) 0, 99L, 1L, "b5", 5L));
            assertThat(buy5.accepted()).isTrue();
            TestAwait.until(
                    () -> {
                        OrderQueryResult active = active(liveOrders);
                        return active.total() == 2
                                && active.orders().stream().allMatch(
                                        o -> o.status() == OrderStatus.NEW.code())
                                && accounts.account(SELLER).frozen(BTC) == 7L
                                && accounts.account(BUYER).frozen(USDT) == 99L;
                    },
                    5_000L, "resting book and frozen balances");

            // 记录生产内存快照，随后关闭生产链路并刷盘 WAL
            OrderQueryResult liveActive = active(liveOrders);
            long liveBidPrice = 99L;
            long liveAskPrice = 106L;

            orderHandler.close();
            orderHandler = null;
            walService.close();
            walService = null;

            // 为每个有 WAL 文件的 Slot 滚动出一个最新空文件，使所有真实记录都位于非最新文件
            rollEmptyLatestFileForAllSlots(walRoot, MessageWalKind.ORDER, SLOT_COUNT);
            rollEmptyLatestFileForAllSlots(walRoot, MessageWalKind.ACCOUNT, SLOT_COUNT);

            // 备份模式回放：不连接 Aeron，只读同一 WAL 目录；内存记录写成明文 JSON 备份，
            // 通过 admin 备份接口保存备份文件路径
            InMemoryBackupAdminPort admin = new InMemoryBackupAdminPort();
            Path backupDir = tempDir.resolve("backup");
            Map<Integer, OrderService.EngineSpec> backupSpecs = new LinkedHashMap<>();
            backupSpecs.put(SYMBOL, new OrderService.EngineSpec(
                    1_024, 1_024,
                    market.baseAccountId(SYMBOL), market.quoteAccountId(SYMBOL)));
            OrderBackupReplayer orderBackup =
                    new OrderBackupReplayer(walRoot, SLOT_COUNT, backupSpecs, admin,
                            backupDir, 5_000_000L);
            AccountPartitions backupAccounts =
                    new AccountPartitions(SLOT_COUNT, market.accountCount());
            seedDemoBalances(backupAccounts, market);
            AccountBackupReplayer accountBackup =
                    new AccountBackupReplayer(walRoot, backupAccounts, admin,
                            backupDir, 5_000_000L);
            try {
                assertThat(orderBackup.replayAvailable()).isPositive();
                assertThat(accountBackup.replayAvailable()).isPositive();
                com.exchange.common.backup.BackupRecord orderLatest = admin.findLatest(
                        BackupModule.ORDER, Math.floorMod(SYMBOL, SLOT_COUNT)).orElseThrow();
                assertThat(Files.exists(Path.of(orderLatest.backupPath()))).isTrue();
                assertThat(orderLatest.backupPath()).endsWith(".json");
                assertThat(admin.findLatest(BackupModule.ACCOUNT, 0)).isPresent();
                assertThat(admin.findLatest(BackupModule.ACCOUNT, 1)).isPresent();
                assertThat(Files.exists(Path.of(
                        admin.findLatest(BackupModule.ACCOUNT, 0).orElseThrow().backupPath())))
                        .isTrue();

                int orderSlot = Math.floorMod(SYMBOL, SLOT_COUNT);
                OrderQueryResult backupActive = orderBackup.service(orderSlot)
                        .queryAdminOrders(0, 0L, 0, 0, 100);
                assertThat(backupActive.total()).isEqualTo(liveActive.total());
                assertThat(backupActive.orders()).extracting(o -> o.orderId())
                        .containsExactlyElementsOf(
                                liveActive.orders().stream().map(o -> o.orderId()).toList());
                assertThat(backupActive.orders()).extracting(o -> o.status())
                        .containsExactlyElementsOf(
                                liveActive.orders().stream().map(o -> o.status()).toList());
                OrderBookSnapshot backupBook = orderBackup.service(orderSlot)
                        .depthSnapshot(SYMBOL, 10, 0L);
                assertThat(backupBook).isNotNull();
                assertThat(backupBook.bestBid()).isEqualTo(liveBidPrice);
                assertThat(backupBook.bestAsk()).isEqualTo(liveAskPrice);
                assertThat(backupBook.bids().get(0).quantity()).isEqualTo(1L);
                assertThat(backupBook.asks().get(0).quantity()).isEqualTo(7L);

                assertBalancesMatch(accounts, backupAccounts, BUYER);
                assertBalancesMatch(accounts, backupAccounts, SELLER);
                assertThat(backupAccounts.total(BTC)).isEqualTo(accounts.total(BTC));
                assertThat(backupAccounts.total(USDT)).isEqualTo(accounts.total(USDT));
                // 生产与备份模式（NOOP 流水出口）重放出的持久化 eventSequence 水位一致。
                for (int slot = 0; slot < SLOT_COUNT; slot++) {
                    assertThat(backupAccounts.engine(slot).eventSequence())
                            .as("eventSequence slot=%s", slot)
                            .isEqualTo(accounts.engine(slot).eventSequence());
                }
                backupAccounts.assertInvariants();
            } finally {
                orderBackup.close();
                accountBackup.close();
            }
        } finally {
            if (orderHandler != null) {
                orderHandler.close();
            }
            if (walService != null) {
                walService.close();
            }
            if (orderServer != null) {
                orderServer.close();
            }
            if (accountServer != null) {
                accountServer.close();
            }
            for (Subscription subscription : orderHistorySubscriptions) {
                if (subscription != null) {
                    subscription.close();
                }
            }
            for (Subscription subscription : tradeHistorySubscriptions) {
                if (subscription != null) {
                    subscription.close();
                }
            }
            if (marketDataSubscription != null) {
                marketDataSubscription.close();
            }
            if (aeron != null) {
                aeron.close();
            }
            driver.close();
        }
    }

    private static OrderQueryResult active(AeronOrderServer orderServer) {
        return orderServer.queryAdminOrders(SYMBOL, 0L, 0, 0, 100);
    }

    private static void rollEmptyLatestFileForAllSlots(
            Path walRoot, MessageWalKind kind, int slotCount) throws Exception {
        for (int slot = 0; slot < slotCount; slot++) {
            if (MessageWalFiles.files(walRoot, kind, slot).isEmpty()) {
                continue;
            }
            // messagesPerFile=1 时重新打开 writer 会立即滚动创建下一个最新空文件
            try (MessageWalWriter ignored =
                    new MessageWalWriter(walRoot, kind, slot, 1)) {
                // 仅创建最新空文件
            }
        }
    }

    private static void seedDemoBalances(AccountPartitions accounts, MarketRegistry market) {
        accounts.deposit(BUYER, market.accountId("USDT"), 1_000_000L);
        accounts.deposit(SELLER, market.accountId("BTC"), 100L);
    }

    private static void assertBalancesMatch(
            AccountPartitions live, AccountPartitions backup, long userId) {
        AccountSlot liveSlot = live.account(userId);
        AccountSlot backupSlot = backup.account(userId);
        for (int accountId = 0; accountId < live.accountCount(); accountId++) {
            assertThat(backupSlot.available(accountId))
                    .as("available userId=%s accountId=%s", userId, accountId)
                    .isEqualTo(liveSlot.available(accountId));
            assertThat(backupSlot.frozen(accountId))
                    .as("frozen userId=%s accountId=%s", userId, accountId)
                    .isEqualTo(liveSlot.frozen(accountId));
        }
    }
}
