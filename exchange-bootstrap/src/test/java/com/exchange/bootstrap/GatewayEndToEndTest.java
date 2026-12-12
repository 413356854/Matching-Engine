package com.exchange.bootstrap;

import static org.assertj.core.api.Assertions.assertThat;

import com.exchange.account.partition.AccountEngine;
import com.exchange.account.settlement.SymbolAssets;
import com.exchange.bootstrap.service.InProcessAccountClient;
import com.exchange.bootstrap.service.InProcessOrderHandler;
import com.exchange.common.api.OrderRequest;
import com.exchange.common.market.OrderStatus;
import com.exchange.common.market.Side;
import com.exchange.gateway.net.GatewayFrames;
import com.exchange.gateway.net.GatewayServer;
import com.exchange.order.entrust.OrderService;
import com.exchange.transport.sbe.MessageHeaderDecoder;
import com.exchange.transport.sbe.OrderAcceptedDecoder;
import com.exchange.transport.sbe.OrderUpdateDecoder;
import com.exchange.transport.sbe.TradeDecoder;
import java.io.DataInputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.net.Socket;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.agrona.concurrent.UnsafeBuffer;
import org.junit.jupiter.api.Test;

class GatewayEndToEndTest {

    private record ResponseFrame(short type, byte[] payload) {
    }

    @Test
    void gatewayToOrderToAccountMatchingAndSettlement() throws Exception {
        SymbolAssets symbolAssets = new SymbolAssets(2, 2);
        symbolAssets.register(1, 0, 1);
        AccountEngine accounts = new AccountEngine(8, 2, 2, symbolAssets, 256, 4096);
        accounts.deposit(101L, 1, 1_000_000L); // buyer quote
        accounts.deposit(202L, 0, 100L);        // seller base

        OrderService orderService = new OrderService(
                new InProcessAccountClient(accounts),
                Map.of(1, new OrderService.EngineSpec(1024, 1024)));
        GatewayServer server =
                new GatewayServer(0, new InProcessOrderHandler(orderService), 1_000);
        int port = server.start();
        try (Socket socket = new Socket("127.0.0.1", port)) {
            socket.setSoTimeout(5_000);
            OutputStream out = socket.getOutputStream();
            DataInputStream in = new DataInputStream(socket.getInputStream());

            writeFrame(out, GatewayFrames.TYPE_NEW_ORDER, GatewayFrames.encodeNewOrder(
                    new OrderRequest(1L, 202L, 1, Side.SELL.code(), (byte) 0, 101L, 10L, "sell-1", 1L)));
            List<ResponseFrame> sellResponses = readFrames(in, 2);
            assertThat(sellResponses.get(0).type()).isEqualTo(GatewayFrames.TYPE_ORDER_ACCEPTED);
            assertThat(sellResponses.get(1).type()).isEqualTo(GatewayFrames.TYPE_ORDER_UPDATE);
            OrderUpdateDecoder sellUpdate = updateDecoder(sellResponses.get(1));
            assertThat(sellUpdate.orderId()).isEqualTo(1L);
            assertThat(sellUpdate.status()).isEqualTo(com.exchange.transport.sbe.OrderStatus.NEW);

            writeFrame(out, GatewayFrames.TYPE_NEW_ORDER, GatewayFrames.encodeNewOrder(
                    new OrderRequest(2L, 101L, 1, Side.BUY.code(), (byte) 0, 101L, 10L, "buy-2", 2L)));
            List<ResponseFrame> buyResponses = readFrames(in, 3);
            assertThat(buyResponses.get(0).type()).isEqualTo(GatewayFrames.TYPE_ORDER_ACCEPTED);
            assertThat(buyResponses.get(1).type()).isEqualTo(GatewayFrames.TYPE_TRADE);
            assertThat(buyResponses.get(2).type()).isEqualTo(GatewayFrames.TYPE_ORDER_UPDATE);

            TradeDecoder trade = new TradeDecoder().wrap(
                    new UnsafeBuffer(buyResponses.get(1).payload()),
                    MessageHeaderDecoder.ENCODED_LENGTH,
                    new MessageHeaderDecoder().wrap(new UnsafeBuffer(buyResponses.get(1).payload()), 0).blockLength(),
                    new MessageHeaderDecoder().wrap(new UnsafeBuffer(buyResponses.get(1).payload()), 0).version());
            assertThat(trade.price()).isEqualTo(101L);
            assertThat(trade.quantity()).isEqualTo(10L);
            assertThat(trade.takerOrderId()).isEqualTo(2L);
            assertThat(trade.makerOrderId()).isEqualTo(1L);

            OrderUpdateDecoder buyUpdate = updateDecoder(buyResponses.get(2));
            assertThat(buyUpdate.status()).isEqualTo(com.exchange.transport.sbe.OrderStatus.FILLED);
            assertThat(buyUpdate.filledQuantity()).isEqualTo(10L);

            // duplicate delivery of the same order must not double-settle
            writeFrame(out, GatewayFrames.TYPE_NEW_ORDER, GatewayFrames.encodeNewOrder(
                    new OrderRequest(2L, 101L, 1, Side.BUY.code(), (byte) 0, 101L, 10L, "buy-2", 2L)));
            List<ResponseFrame> duplicateResponses = readFrames(in, 3);
            assertThat(duplicateResponses.get(1).type()).isEqualTo(GatewayFrames.TYPE_TRADE);
        } finally {
            server.close();
        }

        assertThat(accounts.account(101L).available(1)).isEqualTo(998_990L);
        assertThat(accounts.account(101L).frozen(1)).isZero();
        assertThat(accounts.account(101L).available(0)).isEqualTo(10L);
        assertThat(accounts.account(202L).available(0)).isEqualTo(90L);
        assertThat(accounts.account(202L).available(1)).isEqualTo(1_010L);
        assertThat(accounts.total(0)).isEqualTo(100L);
        assertThat(accounts.total(1)).isEqualTo(1_000_000L);
        accounts.assertInvariants();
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