package com.exchange.gateway.net;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.exchange.common.api.OrderRequest;
import com.exchange.common.api.OrderResult;
import com.exchange.common.market.OrderStatus;
import com.exchange.common.market.RejectReason;
import com.exchange.common.market.Side;
import com.exchange.gateway.order.GatewayOrderHandler;
import com.exchange.transport.sbe.MessageHeaderDecoder;
import com.exchange.transport.sbe.OrderAcceptedDecoder;
import com.exchange.transport.sbe.OrderUpdateDecoder;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.channel.embedded.EmbeddedChannel;
import io.netty.handler.codec.LengthFieldBasedFrameDecoder;
import io.netty.handler.codec.TooLongFrameException;
import java.util.ArrayList;
import java.util.List;
import org.agrona.concurrent.UnsafeBuffer;
import org.junit.jupiter.api.Test;

class GatewayProtocolTest {

    private static final class StubHandler implements GatewayOrderHandler {
        int submits;
        int cancels;

        @Override
        public OrderResult submit(OrderRequest request) {
            submits++;
            return new OrderResult(
                    true, RejectReason.NONE.code(), request.orderId(), request.accountId(),
                    request.symbolId(), request.side(), request.price(), request.quantity(),
                    0L, request.quantity(), OrderStatus.NEW.code(), List.of());
        }

        @Override
        public OrderResult cancel(long orderId, long accountId, int symbolId) {
            cancels++;
            return new OrderResult(
                    true, RejectReason.NONE.code(), orderId, accountId, symbolId, (byte) 0,
                    0L, 0L, 0L, 0L, OrderStatus.CANCELED.code(), List.of());
        }
    }

    private static OrderRequest request(long orderId) {
        return new OrderRequest(orderId, 10L, 1, Side.BUY.code(), (byte) 0, 100L, 5L, "c-" + orderId, 1L);
    }

    private static EmbeddedChannel channel(StubHandler handler, int rate) {
        return new EmbeddedChannel(
                new LengthFieldBasedFrameDecoder(GatewayFrames.MAX_FRAME_BYTES, 0, 4, 0, 4),
                new GatewayHandler(handler, rate));
    }

    private static ByteBuf newOrderFrame(long orderId) {
        return Unpooled.wrappedBuffer(
                GatewayFrames.frame(GatewayFrames.TYPE_NEW_ORDER,
                        GatewayFrames.encodeNewOrder(request(orderId))));
    }

    @Test
    void decodesStickyFramesAndWritesAcceptedAndUpdate() {
        StubHandler handler = new StubHandler();
        EmbeddedChannel channel = channel(handler, 100);
        ByteBuf first = newOrderFrame(1L);
        ByteBuf second = newOrderFrame(2L);
        ByteBuf combined = Unpooled.wrappedBuffer(first, second);
        channel.writeInbound(combined);
        assertThat(handler.submits).isEqualTo(2);

        List<Short> responseTypes = new ArrayList<>();
        ByteBuf outbound;
        while ((outbound = channel.readOutbound()) != null) {
            responseTypes.add(parseFrame(outbound));
        }
        assertThat(responseTypes).containsExactly(
                GatewayFrames.TYPE_ORDER_ACCEPTED, GatewayFrames.TYPE_ORDER_UPDATE,
                GatewayFrames.TYPE_ORDER_ACCEPTED, GatewayFrames.TYPE_ORDER_UPDATE);
        channel.finish();
    }

    @Test
    void handlesHalfFrame() {
        StubHandler handler = new StubHandler();
        EmbeddedChannel channel = channel(handler, 100);
        byte[] frame = GatewayFrames.frame(
                GatewayFrames.TYPE_NEW_ORDER, GatewayFrames.encodeNewOrder(request(3L)));
        channel.writeInbound(Unpooled.wrappedBuffer(frame, 0, 3));
        assertThat(handler.submits).isZero();
        channel.writeInbound(Unpooled.wrappedBuffer(frame, 3, frame.length - 3));
        assertThat(handler.submits).isEqualTo(1);
        channel.finish();
    }

    @Test
    void rejectsOversizedFrame() {
        StubHandler handler = new StubHandler();
        EmbeddedChannel channel = channel(handler, 100);
        ByteBuf oversized = Unpooled.buffer();
        oversized.writeInt(GatewayFrames.MAX_FRAME_BYTES + 1);
        assertThatThrownBy(() -> channel.writeInbound(oversized))
                .isInstanceOf(TooLongFrameException.class);
        channel.finish();
    }

    @Test
    void rateLimitRejectsExcessRequests() {
        StubHandler handler = new StubHandler();
        EmbeddedChannel channel = channel(handler, 1);
        channel.writeInbound(newOrderFrame(10L));
        channel.writeInbound(newOrderFrame(11L));
        assertThat(handler.submits).isEqualTo(1);
        List<Short> responseTypes = new ArrayList<>();
        ByteBuf outbound;
        while ((outbound = channel.readOutbound()) != null) {
            responseTypes.add(parseFrame(outbound));
        }
        assertThat(responseTypes).contains(GatewayFrames.TYPE_ORDER_REJECTED);
        channel.finish();
    }

    private static short parseFrame(ByteBuf frame) {
        int length = frame.readInt();
        short type = frame.readShort();
        byte[] payload = new byte[length - 2];
        frame.readBytes(payload);
        UnsafeBuffer buffer = new UnsafeBuffer(payload);
        MessageHeaderDecoder header = new MessageHeaderDecoder().wrap(buffer, 0);
        if (type == GatewayFrames.TYPE_ORDER_ACCEPTED) {
            OrderAcceptedDecoder decoder = new OrderAcceptedDecoder().wrap(
                    buffer, MessageHeaderDecoder.ENCODED_LENGTH, header.blockLength(), header.version());
            assertThat(decoder.orderId()).isPositive();
        } else if (type == GatewayFrames.TYPE_ORDER_UPDATE) {
            OrderUpdateDecoder decoder = new OrderUpdateDecoder().wrap(
                    buffer, MessageHeaderDecoder.ENCODED_LENGTH, header.blockLength(), header.version());
            assertThat(decoder.remainingQuantity()).isGreaterThanOrEqualTo(0L);
        }
        return type;
    }
}