package com.exchange.admin.trade;

import static org.assertj.core.api.Assertions.assertThat;

import com.exchange.transport.sbe.MessageHeaderDecoder;
import com.exchange.transport.sbe.MessageHeaderEncoder;
import com.exchange.transport.sbe.NewOrderDecoder;
import com.exchange.transport.sbe.OrderAcceptedEncoder;
import com.exchange.transport.sbe.OrderRejectedEncoder;
import com.exchange.transport.sbe.OrderType;
import com.exchange.transport.sbe.RejectReason;
import com.exchange.common.market.Side;
import java.io.DataInputStream;
import java.io.OutputStream;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.function.BiFunction;
import org.agrona.concurrent.UnsafeBuffer;
import org.junit.jupiter.api.Test;

class GatewayTcpClientTest {

    @Test
    void submitOrderSendsSbeFrameAndDecodesAccepted() throws Exception {
        Observed observed = roundTrip((type, payload) -> accepted(9001L), client -> {
            GatewayOrderClient.Ack ack = client.submitOrder(
                    101L, 1, Side.BUY.code(), (byte) 0, 10_000L, 500L, 0L, "req-1");
            assertThat(ack.accepted()).isTrue();
            assertThat(ack.orderId()).isEqualTo(9001L);
        });
        assertThat(observed.type()).isEqualTo(GatewayTcpClient.TYPE_NEW_ORDER);
        UnsafeBuffer buffer = new UnsafeBuffer(observed.payload());
        MessageHeaderDecoder header = new MessageHeaderDecoder().wrap(buffer, 0);
        assertThat(header.templateId()).isEqualTo(NewOrderDecoder.TEMPLATE_ID);
        NewOrderDecoder decoder = new NewOrderDecoder().wrap(
                buffer, MessageHeaderDecoder.ENCODED_LENGTH, header.blockLength(), header.version());
        assertThat(decoder.userId()).isEqualTo(101L);
        assertThat(decoder.symbolId()).isEqualTo(1L);
        assertThat(decoder.side()).isEqualTo(com.exchange.transport.sbe.Side.BUY);
        assertThat(decoder.orderType()).isEqualTo(OrderType.LIMIT);
        assertThat(decoder.price()).isEqualTo(10_000L);
        assertThat(decoder.quantity()).isEqualTo(500L);
        assertThat(decoder.amount()).isZero();
        assertThat(decoder.clientOrderId()).isEqualTo("req-1");
    }

    @Test
    void encodesMarketOrderTypeAndBudgetAmount() {
        byte[] payload = GatewayTcpClient.encodeNewOrder(
                101L, 1, Side.BUY.code(), (byte) 1, 0L, 500L, 5_250_000L, "market-1");
        UnsafeBuffer buffer = new UnsafeBuffer(payload);
        MessageHeaderDecoder header = new MessageHeaderDecoder().wrap(buffer, 0);
        NewOrderDecoder decoder = new NewOrderDecoder().wrap(
                buffer, MessageHeaderDecoder.ENCODED_LENGTH, header.blockLength(), header.version());
        assertThat(decoder.orderType()).isEqualTo(OrderType.MARKET);
        assertThat(decoder.price()).isZero();
        assertThat(decoder.quantity()).isEqualTo(500L);
        assertThat(decoder.amount()).isEqualTo(5_250_000L);
        assertThat(decoder.clientOrderId()).isEqualTo("market-1");
    }

    @Test
    void decodesAcceptedClientOrderIdAndKeepsOrderIdZero() throws Exception {
        Observed observed = roundTrip((type, payload) -> acceptedWithClientOrderId(0L, "req-42"),
                client -> {
                    GatewayOrderClient.Ack ack = client.submitOrder(
                            101L, 1, Side.BUY.code(), (byte) 0, 10_000L, 500L, 0L, "req-42");
                    assertThat(ack.accepted()).isTrue();
                    assertThat(ack.orderId()).isZero();
                    assertThat(ack.clientOrderId()).isEqualTo("req-42");
                });
        assertThat(observed.type()).isEqualTo(GatewayTcpClient.TYPE_NEW_ORDER);
    }

    @Test
    void cancelOrderDecodesRejectedReason() throws Exception {
        Observed observed = roundTrip((type, payload) -> rejected(RejectReason.UNKNOWN_ORDER, 77L),
                client -> {
                    GatewayOrderClient.Ack ack = client.cancelOrder(77L, 101L, 1, "req-2");
                    assertThat(ack.accepted()).isFalse();
                    assertThat(ack.reason()).isEqualTo("UNKNOWN_ORDER");
                    assertThat(ack.orderId()).isEqualTo(77L);
                });
        assertThat(observed.type()).isEqualTo(GatewayTcpClient.TYPE_CANCEL_ORDER);
    }

    private record Observed(short type, byte[] payload) {
    }

    private interface ClientCheck {
        void run(GatewayTcpClient client) throws Exception;
    }

    private static Observed roundTrip(
            BiFunction<Short, byte[], byte[]> responder, ClientCheck check) throws Exception {
        try (ServerSocket server = new ServerSocket(0)) {
            CompletableFuture<Observed> observed = new CompletableFuture<>();
            CompletableFuture<Void> serverTask = CompletableFuture.runAsync(() -> {
                try (Socket socket = server.accept()) {
                    DataInputStream in = new DataInputStream(socket.getInputStream());
                    int length = in.readInt();
                    short type = in.readShort();
                    byte[] payload = new byte[length - 2];
                    in.readFully(payload);
                    observed.complete(new Observed(type, payload));
                    OutputStream out = socket.getOutputStream();
                    out.write(responder.apply(type, payload));
                    out.flush();
                } catch (Exception e) {
                    observed.completeExceptionally(e);
                }
            });
            GatewayTcpClient client = new GatewayTcpClient("127.0.0.1", server.getLocalPort(), 2_000);
            check.run(client);
            Observed result = observed.get(2, TimeUnit.SECONDS);
            serverTask.get(2, TimeUnit.SECONDS);
            return result;
        }
    }

    private static byte[] accepted(long orderId) {
        byte[] payload = new byte[128];
        UnsafeBuffer buffer = new UnsafeBuffer(payload);
        OrderAcceptedEncoder encoder =
                new OrderAcceptedEncoder().wrapAndApplyHeader(buffer, 0, new MessageHeaderEncoder());
        encoder.orderId(orderId).userId(101L).symbolId(1L)
                .side(com.exchange.transport.sbe.Side.BUY).orderType(OrderType.LIMIT)
                .price(10_000L).quantity(500L).timestamp(System.currentTimeMillis());
        byte[] body = Arrays.copyOf(
                payload, MessageHeaderEncoder.ENCODED_LENGTH + encoder.encodedLength());
        return GatewayTcpClient.frame(GatewayTcpClient.TYPE_ORDER_ACCEPTED, body);
    }

    private static byte[] acceptedWithClientOrderId(long orderId, String clientOrderId) {
        byte[] payload = new byte[128];
        UnsafeBuffer buffer = new UnsafeBuffer(payload);
        OrderAcceptedEncoder encoder =
                new OrderAcceptedEncoder().wrapAndApplyHeader(buffer, 0, new MessageHeaderEncoder());
        encoder.orderId(orderId).userId(101L).symbolId(1L)
                .side(com.exchange.transport.sbe.Side.BUY).orderType(OrderType.LIMIT)
                .price(10_000L).quantity(500L).timestamp(System.currentTimeMillis())
                .clientOrderId(clientOrderId);
        byte[] body = Arrays.copyOf(
                payload, MessageHeaderEncoder.ENCODED_LENGTH + encoder.encodedLength());
        return GatewayTcpClient.frame(GatewayTcpClient.TYPE_ORDER_ACCEPTED, body);
    }

    private static byte[] rejected(RejectReason reason, long orderId) {
        byte[] payload = new byte[96];
        UnsafeBuffer buffer = new UnsafeBuffer(payload);
        OrderRejectedEncoder encoder =
                new OrderRejectedEncoder().wrapAndApplyHeader(buffer, 0, new MessageHeaderEncoder());
        encoder.orderId(orderId).userId(101L).symbolId(1L)
                .reason(reason).timestamp(System.currentTimeMillis());
        byte[] body = Arrays.copyOf(
                payload, MessageHeaderEncoder.ENCODED_LENGTH + encoder.encodedLength());
        return GatewayTcpClient.frame(GatewayTcpClient.TYPE_ORDER_REJECTED, body);
    }
}
