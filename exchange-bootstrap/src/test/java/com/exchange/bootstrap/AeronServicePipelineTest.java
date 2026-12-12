package com.exchange.bootstrap;

import static org.assertj.core.api.Assertions.assertThat;

import com.exchange.account.partition.AccountEngine;
import com.exchange.account.settlement.SymbolAssets;
import com.exchange.bootstrap.service.AeronAccountClient;
import com.exchange.bootstrap.service.AeronAccountServer;
import com.exchange.bootstrap.service.AeronOrderHandler;
import com.exchange.bootstrap.service.AeronOrderServer;
import com.exchange.bootstrap.service.AeronSettings;
import com.exchange.common.api.OrderRequest;
import com.exchange.common.market.Side;
import com.exchange.gateway.net.GatewayFrames;
import com.exchange.gateway.net.GatewayServer;
import com.exchange.order.entrust.OrderService;
import com.exchange.transport.aeron.AeronRpcClient;
import com.exchange.transport.sbe.MessageHeaderDecoder;
import com.exchange.transport.sbe.OrderUpdateDecoder;
import com.exchange.transport.sbe.TradeDecoder;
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
import org.agrona.concurrent.UnsafeBuffer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** Multi-service (Gateway/Order/Account) pipeline over Aeron IPC request/response. */
class AeronServicePipelineTest {

    @TempDir
    Path tempDir;

    private record ResponseFrame(short type, byte[] payload) {
    }

    @Test
    void gatewayOrderAccountExchangeOverAeronRpc() throws Exception {
        Path aeronDir = tempDir.resolve("aeron");
        Files.createDirectories(aeronDir);
        MediaDriver driver = MediaDriver.launch(new MediaDriver.Context()
                .aeronDirectoryName(aeronDir.toAbsolutePath().toString())
                .dirDeleteOnStart(true)
                .dirDeleteOnShutdown(true)
                .warnIfDirectoryExists(false));
        AeronSettings settings = new AeronSettings(
                aeronDir, "aeron:ipc", 1_001, 1_007, 1_002, 1_003);
        AeronAccountServer accountServer = null;
        AeronAccountClient accountClient = null;
        AeronOrderServer orderServer = null;
        AeronOrderHandler orderHandler = null;
        GatewayServer gateway = null;
        try {
            SymbolAssets symbols = new SymbolAssets(2, 2);
            symbols.register(1, 0, 1);
            AccountEngine accounts = new AccountEngine(16, 2, 4, symbols, 512, 4096);
            accounts.deposit(101L, 1, 1_000_000L);
            accounts.deposit(202L, 0, 100L);
            accountServer = AeronAccountServer.start(settings, accounts);

            AeronRpcClient accountRpc = AeronRpcClient.open(
                    aeronDir, "aeron:ipc", settings.accountRequestStream(), settings.accountReplyStream());
            accountClient = new AeronAccountClient(accountRpc, 3_000L);
            OrderService orderService = new OrderService(
                    accountClient, Map.of(1, new OrderService.EngineSpec(1024, 1024)));
            orderServer = AeronOrderServer.start(settings, orderService);

            AeronRpcClient orderRpc = AeronRpcClient.open(
                    aeronDir, "aeron:ipc", settings.orderRequestStream(), settings.orderReplyStream());
            orderHandler = new AeronOrderHandler(orderRpc, 3_000L);
            gateway = new GatewayServer(0, orderHandler, 1_000);
            int port = gateway.start();

            try (Socket socket = new Socket("127.0.0.1", port)) {
                socket.setSoTimeout(8_000);
                OutputStream out = socket.getOutputStream();
                DataInputStream in = new DataInputStream(socket.getInputStream());

                writeFrame(out, GatewayFrames.TYPE_NEW_ORDER, GatewayFrames.encodeNewOrder(
                        new OrderRequest(1L, 202L, 1, Side.SELL.code(), (byte) 0, 101L, 10L, "sell-1", 1L)));
                List<ResponseFrame> sellResponses = readFrames(in, 2);
                assertThat(sellResponses.get(0).type()).isEqualTo(GatewayFrames.TYPE_ORDER_ACCEPTED);
                assertThat(sellResponses.get(1).type()).isEqualTo(GatewayFrames.TYPE_ORDER_UPDATE);

                writeFrame(out, GatewayFrames.TYPE_NEW_ORDER, GatewayFrames.encodeNewOrder(
                        new OrderRequest(2L, 101L, 1, Side.BUY.code(), (byte) 0, 101L, 10L, "buy-2", 2L)));
                List<ResponseFrame> buyResponses = readFrames(in, 3);
                assertThat(buyResponses.get(0).type()).isEqualTo(GatewayFrames.TYPE_ORDER_ACCEPTED);
                assertThat(buyResponses.get(1).type()).isEqualTo(GatewayFrames.TYPE_TRADE);
                OrderUpdateDecoder update = updateDecoder(buyResponses.get(2));
                assertThat(update.status()).isEqualTo(com.exchange.transport.sbe.OrderStatus.FILLED);

                TradeDecoder trade = new TradeDecoder().wrap(
                        new UnsafeBuffer(buyResponses.get(1).payload()),
                        MessageHeaderDecoder.ENCODED_LENGTH,
                        new MessageHeaderDecoder().wrap(new UnsafeBuffer(buyResponses.get(1).payload()), 0).blockLength(),
                        new MessageHeaderDecoder().wrap(new UnsafeBuffer(buyResponses.get(1).payload()), 0).version());
                assertThat(trade.price()).isEqualTo(101L);
                assertThat(trade.quantity()).isEqualTo(10L);

                // duplicate delivery over RPC must remain idempotent
                writeFrame(out, GatewayFrames.TYPE_NEW_ORDER, GatewayFrames.encodeNewOrder(
                        new OrderRequest(2L, 101L, 1, Side.BUY.code(), (byte) 0, 101L, 10L, "buy-2", 2L)));
                readFrames(in, 3);
            }


            assertThat(accounts.account(101L).available(1)).isEqualTo(998_990L);
            assertThat(accounts.account(101L).available(0)).isEqualTo(10L);
            assertThat(accounts.account(202L).available(0)).isEqualTo(90L);
            assertThat(accounts.account(202L).available(1)).isEqualTo(1_010L);
            assertThat(accounts.total(1)).isEqualTo(1_000_000L);
        } finally {
            if (gateway != null) {
                gateway.close();
            }
            if (orderHandler != null) {
                orderHandler.close();
            }
            if (orderServer != null) {
                orderServer.close();
            }
            if (accountClient != null) {
                accountClient.close();
            }
            if (accountServer != null) {
                accountServer.close();
            }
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

    private static OrderUpdateDecoder updateDecoder(ResponseFrame frame) {
        UnsafeBuffer buffer = new UnsafeBuffer(frame.payload());
        MessageHeaderDecoder header = new MessageHeaderDecoder().wrap(buffer, 0);
        return new OrderUpdateDecoder().wrap(
                buffer, MessageHeaderDecoder.ENCODED_LENGTH, header.blockLength(), header.version());
    }
}