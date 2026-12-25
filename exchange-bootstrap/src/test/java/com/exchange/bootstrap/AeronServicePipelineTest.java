package com.exchange.bootstrap;

import static org.assertj.core.api.Assertions.assertThat;

import com.exchange.account.partition.AccountPartitions;
import com.exchange.bootstrap.config.MarketRegistry;
import com.exchange.bootstrap.service.AeronAccountServer;
import com.exchange.bootstrap.service.AeronOrderHandler;
import com.exchange.bootstrap.service.AeronOrderServer;
import com.exchange.bootstrap.service.AeronSettings;
import com.exchange.common.api.OrderRequest;
import com.exchange.common.history.HistorySink;
import com.exchange.common.market.Side;
import com.exchange.gateway.net.GatewayFrames;
import com.exchange.gateway.net.GatewayServer;
import com.exchange.order.entrust.OrderService;
import com.exchange.transport.SlotStreamTopology;
import com.exchange.transport.aeron.AeronSupport;
import com.exchange.wal.aeron.WalService;
import io.aeron.Aeron;
import io.aeron.Subscription;
import io.aeron.driver.MediaDriver;
import java.io.DataInputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.net.Socket;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * 三服务（Gateway/Order/Account）异步并行链路：单 Slot 兼容布局
 * （旧 Stream ID 1001/1007 + 1002/1003），验证设计文档 §4 的
 * “接收 → 支付中 → 冻结回执 → 撮合 → 结算”全链路。
 */
class AeronServicePipelineTest {

    @TempDir
    Path tempDir;

    private record ResponseFrame(short type, byte[] payload) {
    }

    @Test
    void gatewayOrderAccountExchangeOverAeronQueues() throws Exception {
        Path aeronDir = tempDir.resolve("aeron");
        Files.createDirectories(aeronDir);
        MediaDriver driver = MediaDriver.launch(new MediaDriver.Context()
                .aeronDirectoryName(aeronDir.toAbsolutePath().toString())
                .dirDeleteOnStart(true)
                .dirDeleteOnShutdown(true)
                .warnIfDirectoryExists(false));
        // 单 Slot 兼容布局：验证升级前 Stream ID（1001/1007 + 1002/1003）仍然可用
        AeronSettings settings = new AeronSettings(
                aeronDir, "aeron:ipc", SlotStreamTopology.single(1_001, 1_007, 1_002, 1_003));
        Aeron aeron = AeronSupport.connect(aeronDir);
        AeronAccountServer accountServer = null;
        AeronOrderServer orderServer = null;
        AeronOrderHandler orderHandler = null;
        WalService walService = null;
        GatewayServer gateway = null;
        Subscription orderHistorySubscription = null;
        Subscription tradeHistorySubscription = null;
        Subscription marketDataSubscription = null;
        try {
            AccountPartitions accounts = new AccountPartitions(1, 2);
            accounts.deposit(101L, 1, 1_000_000L);
            accounts.deposit(202L, 0, 100L);
            // Order 完结后发 order-slot-0-history-aeron；订阅者需在成交前就绪，避免背压。
            orderHistorySubscription = aeron.addSubscription(
                    settings.channel(), settings.orderHistoryStream(0));
            tradeHistorySubscription = aeron.addSubscription(
                    settings.channel(), settings.orderTradeStream(0));
            marketDataSubscription = aeron.addSubscription(
                    settings.channel(), settings.marketDataStream());
            accountServer = AeronAccountServer.start(
                    aeron, settings, accounts,
                    MarketRegistry.of(List.of("BTC", "USDT"), List.of("BTC-USDT")));

            orderServer = AeronOrderServer.start(
                    aeron,
                    settings,
                    Map.of(1, new OrderService.EngineSpec(1_024, 1_024, 0, 1)),
                    HistorySink.NOOP);
            walService = WalService.start(
                    aeron, settings.channel(), settings.streams(), tempDir.resolve("wal"));
            orderHandler = AeronOrderHandler.open(aeron, settings, 3_000L);
            gateway = new GatewayServer(0, orderHandler, 1_000);
            int port = gateway.start();
            final AeronOrderServer startedOrderServer = orderServer;
            final AeronAccountServer startedAccountServer = accountServer;

            try (Socket socket = new Socket("127.0.0.1", port)) {
                socket.setSoTimeout(8_000);
                OutputStream out = socket.getOutputStream();
                DataInputStream in = new DataInputStream(socket.getInputStream());

                writeFrame(out, GatewayFrames.TYPE_NEW_ORDER, GatewayFrames.encodeNewOrder(
                        new OrderRequest(1L, 202L, 1, Side.SELL.code(), (byte) 0, 101L, 10L, "sell-1", 1L)));
                List<ResponseFrame> sellResponses = readFrames(in, 1);
                assertThat(sellResponses.get(0).type()).isEqualTo(GatewayFrames.TYPE_ORDER_ACCEPTED);

                writeFrame(out, GatewayFrames.TYPE_NEW_ORDER, GatewayFrames.encodeNewOrder(
                        new OrderRequest(2L, 101L, 1, Side.BUY.code(), (byte) 0, 101L, 10L, "buy-2", 2L)));
                List<ResponseFrame> buyResponses = readFrames(in, 1);
                assertThat(buyResponses.get(0).type()).isEqualTo(GatewayFrames.TYPE_ORDER_ACCEPTED);
            }

            // 请求端只回入队受理；等待 Order/Account 实际处理与结算收敛
            TestAwait.until(
                    () -> accounts.account(101L).available(1) == 998_990L
                            && accounts.account(101L).available(0) == 10L
                            && accounts.account(202L).available(0) == 90L
                            && accounts.account(202L).available(1) == 1_010L,
                    5_000L,
                    "buyer/seller balances");
            TestAwait.until(
                    () -> startedOrderServer.newOrderCount(0) == 2L,
                    5_000L,
                    "order processing");
            TestAwait.until(
                    () -> startedAccountServer.freezeCount(0) == 2L,
                    5_000L,
                    "freeze count");
            assertThat(accounts.account(101L).available(0)).isEqualTo(10L);
            assertThat(accounts.account(202L).available(0)).isEqualTo(90L);
            assertThat(accounts.account(202L).available(1)).isEqualTo(1_010L);
            assertThat(accounts.total(1)).isEqualTo(1_000_000L);
            assertThat(orderServer.newOrderCount(0)).isEqualTo(2L);
            assertThat(accountServer.freezeCount(0)).isEqualTo(2L);
            TestAwait.until(() -> {
                String orderFlows = startedOrderServer.flowTimingJson();
                String accountFlows = startedAccountServer.flowTimingJson();
                return orderFlows.contains(
                                "{\"flow\":\"order.insert.newOrder\",\"count\":2,")
                        && orderFlows.contains(
                                "{\"flow\":\"order.update.freezeAck\",\"count\":2,")
                        && accountFlows.contains(
                                "{\"flow\":\"account.freeze\",\"count\":2,")
                        && accountFlows.contains(
                                "{\"flow\":\"account.settle\",\"count\":2,");
            }, 5_000L, "per-flow timings flushed after command handling");
            assertThat(startedOrderServer.flowTimingJson())
                    .contains("\"service\":\"order\"",
                            "\"flow\":\"order.update.cancel\",\"slot\":0,\"count\":0,");
            assertThat(startedAccountServer.flowTimingJson())
                    .contains("\"service\":\"account\"",
                            "\"elapsedMs\":",
                            "\"coarse\":[{\"flow\":\"account.freeze\"",
                            "\"flow\":\"account.settle\"",
                            "\"threads\":[{\"slot\":0,\"thread\":\"account-slot-0\"",
                            "{\"flow\":\"account.release\",\"count\":0,",
                            "{\"flow\":\"account.deposit\",\"count\":0,");
            // 队列消息已由 WAL 模块写入 WAL 文件（每 1000 个批次记录一个文件）
            assertThat(tempDir.resolve("wal/order/0/order-0-wal-1-1000.bin")).exists();
            assertThat(tempDir.resolve("wal/account/0/account-0-wal-1-1000.bin")).exists();
            assertThat(walService.orderDistributed()).isPositive();
            assertThat(walService.accountDistributed()).isPositive();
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
            if (accountServer != null) {
                accountServer.close();
            }
            if (orderHistorySubscription != null) {
                orderHistorySubscription.close();
            }
            if (tradeHistorySubscription != null) {
                tradeHistorySubscription.close();
            }
            if (marketDataSubscription != null) {
                marketDataSubscription.close();
            }
            aeron.close();
            driver.close();
        }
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
