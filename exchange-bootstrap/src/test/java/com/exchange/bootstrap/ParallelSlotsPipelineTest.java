package com.exchange.bootstrap;

import static org.assertj.core.api.Assertions.assertThat;

import com.exchange.account.partition.AccountPartitions;
import com.exchange.bootstrap.config.MarketRegistry;
import com.exchange.bootstrap.service.AeronAccountServer;
import com.exchange.bootstrap.service.AeronOrderHandler;
import com.exchange.bootstrap.service.AeronOrderServer;
import com.exchange.bootstrap.service.AeronSettings;
import com.exchange.common.api.OrderRequest;
import com.exchange.common.api.OrderResult;
import com.exchange.common.history.HistorySink;
import com.exchange.common.market.Side;
import com.exchange.common.routing.SlotRouter;
import com.exchange.order.entrust.OrderService;
import com.exchange.transport.SlotStreamTopology;
import com.exchange.transport.aeron.AeronSupport;
import com.exchange.wal.aeron.WalService;
import io.aeron.Aeron;
import io.aeron.Subscription;
import io.aeron.driver.MediaDriver;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * 全量并行布局（2 Order Slot + 2 Account Slot，当前默认值）端到端验证。
 *
 * <p>2 个交易对各落在不同 Order Slot、2 对买卖账户落在不同 Account Slot：
 * 2 个线程同时下单，消息经四条 Order/Account WAL 入口队列落盘后分发，每个交易对只由自己的 Matching
 * Worker 撮合，冻结/结算按账户 Slot 并行，最后逐资产校验账本守恒与 WAL 文件落地。</p>
 */
class ParallelSlotsPipelineTest {

    private static final int SLOT_COUNT = 2;
    private static final int SYMBOL_COUNT = 2;
    private static final long QTY = 5L;
    private static final long PRICE = 100L;

    @TempDir
    Path tempDir;

    @Test
    void twoOrderSlotsAndTwoAccountSlotsProcessInParallel() throws Exception {
        Path aeronDir = tempDir.resolve("aeron");
        Files.createDirectories(aeronDir);
        MediaDriver driver = MediaDriver.launch(new MediaDriver.Context()
                .aeronDirectoryName(aeronDir.toAbsolutePath().toString())
                .dirDeleteOnStart(true)
                .dirDeleteOnShutdown(true)
                .warnIfDirectoryExists(false));

        List<String> accountNames = new ArrayList<>(SYMBOL_COUNT * 2);
        List<String> symbols = new ArrayList<>(SYMBOL_COUNT);
        for (int i = 0; i < SYMBOL_COUNT; i++) {
            accountNames.add("BASE" + i);
            accountNames.add("QUOTE" + i);
            symbols.add("BASE" + i + "-QUOTE" + i);
        }
        MarketRegistry market = MarketRegistry.of(accountNames, symbols);
        AeronSettings settings = new AeronSettings(
                aeronDir, "aeron:ipc", SlotStreamTopology.defaults());
        AccountPartitions accounts = new AccountPartitions(
                SLOT_COUNT, market.accountCount());

        // 卖方/买方账户 ID 刻意让买卖双方落在不同 Account Slot，覆盖跨 Slot 结算
        long[] sellers = new long[SYMBOL_COUNT];
        long[] buyers = new long[SYMBOL_COUNT];
        for (int i = 0; i < SYMBOL_COUNT; i++) {
            sellers[i] = 2_001L + i;
            buyers[i] = 3_100L + i;
            accounts.deposit(sellers[i], market.accountId("BASE" + i), 100L);
            accounts.deposit(buyers[i], market.accountId("QUOTE" + i), 1_000_000L);
        }

        Aeron aeron = AeronSupport.connect(aeronDir);
        AeronAccountServer accountServer = null;
        AeronOrderServer orderServer = null;
        AeronOrderHandler orderHandler = null;
        WalService walService = null;
        Subscription[] orderHistorySubscriptions = new Subscription[SLOT_COUNT];
        Subscription[] tradeHistorySubscriptions = new Subscription[SLOT_COUNT];
        Subscription marketDataSubscription = null;
        try {
            // 每个 Order Slot 完结写历史流、成交写成交流，都需要订阅者排空。
            for (int slot = 0; slot < SLOT_COUNT; slot++) {
                orderHistorySubscriptions[slot] = aeron.addSubscription(
                        settings.channel(), settings.orderHistoryStream(slot));
                tradeHistorySubscriptions[slot] = aeron.addSubscription(
                        settings.channel(), settings.orderTradeStream(slot));
            }
            // 行情队列（共享单条）：Order update 线程成交后发送聚合行情，需要订阅排空。
            marketDataSubscription = aeron.addSubscription(
                    settings.channel(), settings.marketDataStream());
            accountServer = AeronAccountServer.start(aeron, settings, accounts, market);

            Map<Integer, OrderService.EngineSpec> engines = new LinkedHashMap<>();
            for (int symbolId : market.symbolIds()) {
                engines.put(symbolId, new OrderService.EngineSpec(
                        1_024, 1_024,
                        market.baseAccountId(symbolId), market.quoteAccountId(symbolId)));
            }
            orderServer = AeronOrderServer.start(
                    aeron, settings, engines, HistorySink.NOOP);
            walService = WalService.start(
                    aeron, settings.channel(), settings.streams(), tempDir.resolve("wal"));
            orderHandler = AeronOrderHandler.open(aeron, settings, 3_000L);
            final AeronOrderHandler gatewayOrders = orderHandler;

            // 2 个交易对并发下单：每个线程只碰自己交易对（也就是自己的 Order Slot）
            ExecutorService workers = Executors.newFixedThreadPool(SYMBOL_COUNT);
            CountDownLatch start = new CountDownLatch(1);
            List<Future<OrderResult>> buyFutures = new ArrayList<>();
            try {
                for (int i = 0; i < SYMBOL_COUNT; i++) {
                    final int index = i;
                    final int symbolId = i + 1;
                    final long seller = sellers[index];
                    final long buyer = buyers[index];
                    buyFutures.add(workers.submit(() -> {
                        start.await(5, TimeUnit.SECONDS);
                        OrderResult sell = gatewayOrders.submit(new OrderRequest(
                                10_000L + index, seller, symbolId, Side.SELL.code(), (byte) 0,
                                PRICE, QTY, "sell-" + index, 1L));
                        assertThat(sell.accepted()).isTrue();
                        return gatewayOrders.submit(new OrderRequest(
                                20_000L + index, buyer, symbolId, Side.BUY.code(), (byte) 0,
                                PRICE, QTY, "buy-" + index, 2L));
                    }));
                }
                start.countDown();
                for (Future<OrderResult> future : buyFutures) {
                    OrderResult buy = future.get(30, TimeUnit.SECONDS);
                    assertThat(buy.accepted()).isTrue();
                }
            } finally {
                workers.shutdownNow();
            }

            // 结算腿异步回执：先等全 Slot 结算完成，再核对账本
            TestAwait.until(
                    () -> {
                        for (int i = 0; i < SYMBOL_COUNT; i++) {
                            int base = market.accountId("BASE" + i);
                            int quote = market.accountId("QUOTE" + i);
                            if (accounts.account(sellers[i]).available(quote) != PRICE * QTY
                                    || accounts.account(sellers[i]).available(base) != 100L - QTY
                                    || accounts.account(buyers[i]).available(base) != QTY
                                    || accounts.account(buyers[i]).available(quote)
                                            != 1_000_000L - PRICE * QTY) {
                                return false;
                            }
                        }
                        return true;
                    },
                    5_000L,
                    "all settlement legs");

            // 账本核对：每个交易对的 base/quote 总量守恒
            for (int i = 0; i < SYMBOL_COUNT; i++) {
                int base = market.accountId("BASE" + i);
                int quote = market.accountId("QUOTE" + i);
                assertThat(accounts.total(base)).isEqualTo(100L);
                assertThat(accounts.total(quote)).isEqualTo(1_000_000L);
                assertThat(accounts.account(buyers[i]).available(base)).isEqualTo(QTY);
                assertThat(accounts.account(buyers[i]).available(quote)).isEqualTo(1_000_000L - PRICE * QTY);
                assertThat(accounts.account(sellers[i]).available(base)).isEqualTo(100L - QTY);
                assertThat(accounts.account(sellers[i]).available(quote)).isEqualTo(PRICE * QTY);
            }
            accounts.assertInvariants();

            // 每个 Order Slot 恰好处理 2 笔新单（卖 + 买），证明路由没有把委托打到别的 Slot
            for (int slot = 0; slot < SLOT_COUNT; slot++) {
                assertThat(orderServer.newOrderCount(slot)).isEqualTo(2L);
            }
            // 2 个 Account Slot 都参与了冻结/结算（买卖账户故意跨 Slot）
            for (int slot = 0; slot < SLOT_COUNT; slot++) {
                assertThat(accountServer.handledCount(slot)).isPositive();
                assertThat(tempDir.resolve(
                        "wal/order/" + slot + "/order-" + slot + "-wal-1-1000.bin")).exists();
                assertThat(tempDir.resolve(
                        "wal/account/" + slot + "/account-" + slot + "-wal-1-1000.bin")).exists();
            }
            // 账户路由：AccountSlot = slot(userId) = userId mod 2
            assertThat(accounts.slotOf(buyers[0])).isEqualTo(SlotRouter.accountSlot(buyers[0], SLOT_COUNT));
            assertThat(accounts.slotOf(sellers[0])).isNotEqualTo(accounts.slotOf(buyers[0]));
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
            aeron.close();
            driver.close();
        }
    }
}
