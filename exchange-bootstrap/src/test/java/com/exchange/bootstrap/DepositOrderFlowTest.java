package com.exchange.bootstrap;

import static org.assertj.core.api.Assertions.assertThat;

import com.exchange.account.AccountResult;
import com.exchange.account.partition.AccountPartitions;
import com.exchange.bootstrap.config.MarketRegistry;
import com.exchange.bootstrap.service.AeronAccountServer;
import com.exchange.bootstrap.service.AeronOrderHandler;
import com.exchange.bootstrap.service.AeronOrderServer;
import com.exchange.bootstrap.service.AeronSettings;
import com.exchange.common.api.OrderRequest;
import com.exchange.common.history.HistorySink;
import com.exchange.common.market.Side;
import com.exchange.common.routing.SlotRouter;
import com.exchange.common.rpc.AccountCommandCodec;
import com.exchange.gateway.net.GatewayFrames;
import com.exchange.gateway.net.GatewayServer;
import com.exchange.order.entrust.OrderService;
import com.exchange.transport.SlotStreamTopology;
import com.exchange.transport.aeron.AeronSupport;
import com.exchange.wal.aeron.WalService;
import io.aeron.Aeron;
import io.aeron.Publication;
import io.aeron.Subscription;
import io.aeron.driver.MediaDriver;
import java.io.DataInputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.net.Socket;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.LockSupport;
import org.agrona.concurrent.UnsafeBuffer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * 并行异步链路：充值（admin → account 队列）与双交易对下单全链路。
 *
 * <p>2 + 2 Slot 布局下，两个交易对落在不同 Order Slot、买卖双方落在不同 Account Slot：
 * 验证“新单 → 支付中 → 冻结回执 → 撮合 → 结算腿”的完整异步消息流，以及逐 Slot 路由。</p>
 */
class DepositOrderFlowTest {

    @TempDir
    Path tempDir;

    private record ResponseFrame(short type, byte[] payload) {
    }

    @Test
    void adminDepositThenOrdersFillOnBothSymbols() throws Exception {
        Path aeronDir = tempDir.resolve("aeron");
        Files.createDirectories(aeronDir);
        MediaDriver driver = MediaDriver.launch(new MediaDriver.Context()
                .aeronDirectoryName(aeronDir.toAbsolutePath().toString())
                .dirDeleteOnStart(true)
                .dirDeleteOnShutdown(true)
                .warnIfDirectoryExists(false));

        MarketRegistry market = MarketRegistry.of(
                MarketRegistry.DEFAULT_ACCOUNTS, MarketRegistry.DEFAULT_SYMBOLS);
        // 2 Order Slot：symbol 1 -> slot 1，symbol 2 -> slot 0
        // 2 Account Slot：1001 -> slot 1，2002 -> slot 0
        SlotStreamTopology topology = new SlotStreamTopology(2, 1_000, 1_100, 2, 2_000, 2_100);
        AeronSettings settings = new AeronSettings(aeronDir, "aeron:ipc", topology);
        AccountPartitions accounts = new AccountPartitions(
                2, market.accountCount());

        Aeron aeron = AeronSupport.connect(aeronDir);
        AeronAccountServer accountServer = null;
        AeronOrderServer orderServer = null;
        AeronOrderHandler orderHandler = null;
        WalService walService = null;
        GatewayServer gateway = null;
        AdminChannel admin = null;
        Subscription[] orderHistorySubscriptions = new Subscription[topology.orderSlotCount()];
        Subscription[] tradeHistorySubscriptions = new Subscription[topology.orderSlotCount()];
        Subscription marketDataSubscription = null;
        try {
            accountServer = AeronAccountServer.start(aeron, settings, accounts, market);
            walService = WalService.start(
                    aeron, settings.channel(), settings.streams(), tempDir.resolve("wal"));
            admin = new AdminChannel(aeron, settings, 2);
            long buyer = 1_001L;   // account slot 1
            long seller = 2_002L;  // account slot 0
            assertThat(admin.deposit(buyer, market.accountId("USDT"), 1_000_000L).available()).isEqualTo(1_000_000L);
            assertThat(admin.deposit(seller, market.accountId("BTC"), 100L).available()).isEqualTo(100L);
            assertThat(admin.deposit(seller, market.accountId("ETH"), 50L).available()).isEqualTo(50L);
            // 未知币种账户：账户服务返回 INVALID，余额不变
            AccountCommandCodec.DepositAck unknown = admin.deposit(seller, 99, 10L);
            assertThat(unknown.result()).isEqualTo(AccountResult.INVALID);
            assertThat(unknown.accountId()).isEqualTo(99);

            Map<Integer, OrderService.EngineSpec> engines = new LinkedHashMap<>();
            for (int symbolId : market.symbolIds()) {
                engines.put(symbolId, new OrderService.EngineSpec(
                        1_024, 1_024,
                        market.baseAccountId(symbolId), market.quoteAccountId(symbolId)));
            }
            // 委托完结写历史流、成交写成交流：两个 Order Slot 都需要订阅者，避免背压。
            for (int slot = 0; slot < orderHistorySubscriptions.length; slot++) {
                orderHistorySubscriptions[slot] = aeron.addSubscription(
                        settings.channel(), settings.orderHistoryStream(slot));
                tradeHistorySubscriptions[slot] = aeron.addSubscription(
                        settings.channel(), settings.orderTradeStream(slot));
            }
            // 行情队列由 Order update 线程发往 marketdata；测试里订阅排空避免背压。
            marketDataSubscription = aeron.addSubscription(
                    settings.channel(), settings.marketDataStream());
            orderServer = AeronOrderServer.start(aeron, settings, engines, HistorySink.NOOP);

            orderHandler = AeronOrderHandler.open(aeron, settings, 3_000L);
            gateway = new GatewayServer(0, orderHandler, 1_000);
            int port = gateway.start();

            try (Socket socket = new Socket("127.0.0.1", port)) {
                socket.setSoTimeout(8_000);
                OutputStream out = socket.getOutputStream();
                DataInputStream in = new DataInputStream(socket.getInputStream());
                long orderId = 1L;
                for (int symbolId : market.symbolIds()) {
                    long price = symbolId == 1 ? 100L : 20L;
                    long qty = symbolId == 1 ? 10L : 5L;
                    fill(out, in, orderId++, seller, symbolId, Side.SELL, price, qty);
                    fill(out, in, orderId++, buyer, symbolId, Side.BUY, price, qty);
                }
            }

            // 结算腿异步回执：等待买卖双方余额都收敛
            TestAwait.until(
                    () -> accounts.account(buyer).available(1) == 998_900L
                            && accounts.account(seller).available(1) == 1_100L
                            && accounts.account(buyer).available(0) == 10L
                            && accounts.account(buyer).available(2) == 5L
                            && accounts.account(seller).available(0) == 90L
                            && accounts.account(seller).available(2) == 45L,
                    5_000L,
                    "settlement balances");
            // 买方：USDT 支出 10*100 + 5*20；收到 10 BTC、5 ETH
            assertThat(accounts.account(buyer).available(0)).isEqualTo(10L);
            assertThat(accounts.account(buyer).available(2)).isEqualTo(5L);
            // 卖方：卖出 10 BTC、5 ETH 收到 1_100 USDT
            assertThat(accounts.account(seller).available(0)).isEqualTo(90L);
            assertThat(accounts.account(seller).available(2)).isEqualTo(45L);
            accounts.assertInvariants();

            // BTC-USDT（symbol 1）全部落在 Order Slot 1，ETH-USDT（symbol 2）全部落在 Order Slot 0
            assertThat(orderServer.newOrderCount(1)).isEqualTo(2L);
            assertThat(orderServer.newOrderCount(0)).isEqualTo(2L);
            // 两个 Account Slot 都参与了冻结/结算
            assertThat(accountServer.freezeCount(0)).isPositive();
            assertThat(accountServer.freezeCount(1)).isPositive();
            assertThat(accountServer.settleCount(0)).isPositive();
            assertThat(accountServer.settleCount(1)).isPositive();
        } finally {
            if (gateway != null) {
                gateway.close();
            }
            if (orderHandler != null) {
                orderHandler.close();
            }
            if (walService != null) {
                walService.close();
            }
            if (orderServer != null) {
                orderServer.close();
            }
            if (admin != null) {
                admin.close();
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

    /** 测试用的 admin -> Account 充值通道（与 exchange-admin 的 AeronAccountRpcPort 协议一致）。 */
    private static final class AdminChannel implements AutoCloseable {

        private final Publication publication;
        private final Subscription[] subscriptions;
        private final AtomicLong correlation = new AtomicLong(10_000L);

        AdminChannel(Aeron aeron, AeronSettings settings, int slotCount) {
            this.publication = aeron.addPublication(
                    settings.channel(), settings.accountSettleWalStream());
            this.subscriptions = new Subscription[slotCount];
            for (int slot = 0; slot < slotCount; slot++) {
                subscriptions[slot] = aeron.addSubscription(
                        settings.channel(), settings.accountReplyStream(slot));
            }
        }

        AccountCommandCodec.DepositAck deposit(long userId, int accountId, long amount) {
            int slot = SlotRouter.accountSlot(userId, subscriptions.length);
            long correlationId = correlation.incrementAndGet();
            byte[] payload = AccountCommandCodec.encodeDeposit(correlationId, userId, accountId, amount);
            UnsafeBuffer buffer = new UnsafeBuffer(payload);
            long sendDeadline = System.nanoTime() + 2_000_000_000L;
            while (publication.offer(buffer, 0, payload.length) < 0L) {
                if (System.nanoTime() > sendDeadline) {
                    throw new IllegalStateException("deposit send timeout");
                }
                LockSupport.parkNanos(200L);
            }
            AccountCommandCodec.DepositAck[] holder = new AccountCommandCodec.DepositAck[1];
            long deadline = System.nanoTime() + 3_000_000_000L;
            while (holder[0] == null) {
                subscriptions[slot].poll((buffer0, offset, length, header) -> {
                    byte[] response = new byte[length];
                    buffer0.getBytes(offset, response);
                    AccountCommandCodec.DepositAck ack = AccountCommandCodec.decodeDepositAck(response);
                    if (ack.correlationId() == correlationId) {
                        holder[0] = ack;
                    }
                }, 16);
                if (holder[0] == null) {
                    if (System.nanoTime() > deadline) {
                        throw new IllegalStateException("deposit ack timeout");
                    }
                    TestAwait.sleep(1L);
                }
            }
            return holder[0];
        }

        @Override
        public void close() {
            for (Subscription subscription : subscriptions) {
                subscription.close();
            }
            publication.close();
        }
    }

    private static void fill(
            OutputStream out,
            DataInputStream in,
            long orderId,
            long userId,
            int symbolId,
            Side side,
            long price,
            long quantity) throws IOException {
        writeFrame(out, GatewayFrames.TYPE_NEW_ORDER, GatewayFrames.encodeNewOrder(
                new OrderRequest(orderId, userId, symbolId, side.code(), (byte) 0,
                        price, quantity, (side == Side.SELL ? "sell-" : "buy-") + orderId, orderId)));
        List<ResponseFrame> accepted = readFrames(in, 1);
        assertThat(accepted.get(0).type()).isEqualTo(GatewayFrames.TYPE_ORDER_ACCEPTED);
    }

    private static void writeFrame(OutputStream out, short type, byte[] payload) throws IOException {
        out.write(GatewayFrames.frame(type, payload));
        out.flush();
    }

    private static List<ResponseFrame> readFrames(DataInputStream in, int count) throws IOException {
        List<ResponseFrame> frames = new ArrayList<>();
        for (int i = 0; i < count; i++) {
            int length = in.readInt();
            short type = in.readShort();
            byte[] payload = new byte[length - 2];
            in.readFully(payload);
            frames.add(new ResponseFrame(type, payload));
        }
        return frames;
    }
}
