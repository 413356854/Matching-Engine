package com.exchange.gateway.net;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.exchange.common.api.OrderQueryRequest;
import com.exchange.common.api.OrderQueryResult;
import com.exchange.common.api.OrderRequest;
import com.exchange.common.api.OrderResult;
import com.exchange.common.api.OrderSummary;
import com.exchange.common.market.OrderStatus;
import com.exchange.common.market.RejectReason;
import com.exchange.common.market.Side;
import com.exchange.gateway.order.GatewayOrderHandler;
import com.exchange.transport.sbe.MessageHeaderDecoder;
import com.exchange.transport.sbe.NewOrderDecoder;
import com.exchange.transport.sbe.OrderAcceptedDecoder;
import com.exchange.transport.sbe.OrderRejectedDecoder;
import com.exchange.transport.sbe.OrderType;
import com.exchange.transport.sbe.OrderListQueryDecoder;
import com.exchange.transport.sbe.OrderListResponseDecoder;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.channel.embedded.EmbeddedChannel;
import io.netty.handler.codec.LengthFieldBasedFrameDecoder;
import io.netty.handler.codec.TooLongFrameException;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import org.agrona.concurrent.UnsafeBuffer;
import org.junit.jupiter.api.Test;

class GatewayProtocolTest {

    private static final class StubHandler implements GatewayOrderHandler {
        int submits;
        int cancels;
        int queries;
        boolean rejectNext;
        OrderQueryRequest lastQuery;
        private final List<OrderRequest> requests = new ArrayList<>();

        @Override
        public OrderResult submit(OrderRequest request) {
            submits++;
            requests.add(request);
            if (rejectNext) {
                rejectNext = false;
                return new OrderResult(
                        false, RejectReason.QUEUE_FULL.code(), 0L, request.userId(),
                        request.symbolId(), request.side(), 0L, 0L, 0L, 0L, (byte) 4, List.of());
            }
            // 与真实 WAL 链路一致：Gateway 不再生成 orderId，固定返回 0 占位。
            return new OrderResult(
                    true, RejectReason.NONE.code(), 0L, request.userId(),
                    request.symbolId(), request.side(), request.price(), request.quantity(),
                    0L, request.quantity(), OrderStatus.NEW.code(), List.of());
        }

        @Override
        public OrderResult cancel(long orderId, long userId, int symbolId) {
            cancels++;
            return new OrderResult(
                    true, RejectReason.NONE.code(), orderId, userId, symbolId, (byte) 0,
                    0L, 0L, 0L, 0L, OrderStatus.CANCELED.code(), List.of());
        }

        @Override
        public OrderQueryResult query(OrderQueryRequest request) {
            queries++;
            lastQuery = request;
            OrderSummary order = new OrderSummary(
                    7L, request.userId(), 1, Side.BUY.code(),
                    100L, 5L, 2L, 3L, OrderStatus.PARTIALLY_FILLED.code(), 1_000L);
            return new OrderQueryResult(List.of(order), 1);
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
    void decodesStickyFramesAndWritesAccepted() {
        StubHandler handler = new StubHandler();
        EmbeddedChannel channel = channel(handler, 100);
        ByteBuf first = newOrderFrame(1L);
        ByteBuf second = newOrderFrame(2L);
        ByteBuf combined = Unpooled.wrappedBuffer(first, second);
        channel.writeInbound(combined);
        assertThat(handler.submits).isEqualTo(2);

        List<DecodedFrame> responses = new ArrayList<>();
        ByteBuf outbound;
        while ((outbound = channel.readOutbound()) != null) {
            responses.add(parseFrame(outbound));
        }
        assertThat(responses).extracting(DecodedFrame::type).containsExactly(
                GatewayFrames.TYPE_ORDER_ACCEPTED, GatewayFrames.TYPE_ORDER_ACCEPTED);
        // Gateway 不再返回 orderId（固定占位 0），同步帧原样回传用户 clientOrderId。
        assertThat(responses).extracting(DecodedFrame::orderId).containsExactly(0L, 0L);
        assertThat(responses).extracting(DecodedFrame::clientOrderId)
                .containsExactly("c-1", "c-2");
        // 请求端传入的 orderId 不生效，进入 GatewayOrderHandler 时被清零，由 WAL 分配。
        assertThat(handler.requests).hasSize(2);
        assertThat(handler.requests).allMatch(request -> request.orderId() == 0L);
        channel.finish();
    }

    @Test
    void rejectedResponseEchoesClientOrderIdAndKeepsOrderIdZero() {
        StubHandler handler = new StubHandler();
        handler.rejectNext = true;
        EmbeddedChannel channel = channel(handler, 100);
        channel.writeInbound(newOrderFrame(42L));
        ByteBuf outbound = channel.readOutbound();
        assertThat(outbound).isNotNull();
        int length = outbound.readInt();
        assertThat(outbound.readShort()).isEqualTo(GatewayFrames.TYPE_ORDER_REJECTED);
        byte[] payload = new byte[length - 2];
        outbound.readBytes(payload);
        UnsafeBuffer buffer = new UnsafeBuffer(payload);
        MessageHeaderDecoder header = new MessageHeaderDecoder().wrap(buffer, 0);
        OrderRejectedDecoder rejected = new OrderRejectedDecoder().wrap(
                buffer, MessageHeaderDecoder.ENCODED_LENGTH,
                header.blockLength(), header.version());
        assertThat(rejected.orderId()).isZero();
        assertThat(rejected.reason()).isEqualTo(com.exchange.transport.sbe.RejectReason.QUEUE_FULL);
        assertThat(rejected.clientOrderId()).isEqualTo("c-42");
        channel.finish();
    }

    @Test
    void decodesMarketOrderTypeAndBudgetAmount() {
        StubHandler handler = new StubHandler();
        EmbeddedChannel channel = channel(handler, 100);
        OrderRequest market = new OrderRequest(
                0L, 10L, 1, Side.BUY.code(), (byte) 1, 0L, 5L, "m-1", 1L, 5_250_000L);
        channel.writeInbound(Unpooled.wrappedBuffer(GatewayFrames.frame(
                GatewayFrames.TYPE_NEW_ORDER, GatewayFrames.encodeNewOrder(market))));
        assertThat(handler.requests).singleElement().satisfies(request -> {
            assertThat(request.orderType()).isEqualTo((byte) 1);
            assertThat(request.price()).isZero();
            assertThat(request.quantity()).isEqualTo(5L);
            assertThat(request.amount()).isEqualTo(5_250_000L);
        });
        ByteBuf outbound = channel.readOutbound();
        assertThat(outbound).isNotNull();
        int length = outbound.readInt();
        short type = outbound.readShort();
        assertThat(type).isEqualTo(GatewayFrames.TYPE_ORDER_ACCEPTED);
        byte[] responsePayload = new byte[length - 2];
        outbound.readBytes(responsePayload);
        UnsafeBuffer responseBuffer = new UnsafeBuffer(responsePayload);
        MessageHeaderDecoder header = new MessageHeaderDecoder().wrap(responseBuffer, 0);
        OrderAcceptedDecoder accepted = new OrderAcceptedDecoder().wrap(
                responseBuffer, MessageHeaderDecoder.ENCODED_LENGTH,
                header.blockLength(), header.version());
        assertThat(accepted.orderType()).isEqualTo(OrderType.MARKET);
        assertThat(accepted.orderId()).isZero();
        assertThat(accepted.clientOrderId()).isEqualTo("m-1");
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
        List<DecodedFrame> responses = new ArrayList<>();
        ByteBuf outbound;
        while ((outbound = channel.readOutbound()) != null) {
            responses.add(parseFrame(outbound));
        }
        assertThat(responses).extracting(DecodedFrame::type).containsExactly(
                GatewayFrames.TYPE_ORDER_ACCEPTED, GatewayFrames.TYPE_ORDER_REJECTED);
        assertThat(responses.get(1).orderId()).isZero();
        assertThat(responses.get(1).clientOrderId()).isEqualTo("c-11");
        channel.finish();
    }

    @Test
    void encodeNewOrderIsThreadSafe() throws Exception {
        int threads = 8;
        int iterations = 2_000;
        ExecutorService pool = Executors.newFixedThreadPool(threads);
        CountDownLatch start = new CountDownLatch(1);
        List<Future<?>> futures = new ArrayList<>();
        for (int thread = 0; thread < threads; thread++) {
            final int threadIndex = thread;
            futures.add(pool.submit(() -> {
                start.await();
                for (int i = 0; i < iterations; i++) {
                    long orderId = threadIndex * 1_000_000L + i + 1L;
                    OrderRequest request = new OrderRequest(
                            orderId, orderId % 100_000L + 1L, 1, Side.SELL.code(), (byte) 0,
                            100L + threadIndex, 1L + i, "concurrent-" + orderId, 123L);
                    // encodeNewOrder 直接返回 SBE payload（不含 length/type 帧头）
                    byte[] payload = GatewayFrames.encodeNewOrder(request);
                    UnsafeBuffer buffer = new UnsafeBuffer(payload);
                    MessageHeaderDecoder header = new MessageHeaderDecoder().wrap(buffer, 0);
                    NewOrderDecoder decoder = new NewOrderDecoder().wrap(
                            buffer, MessageHeaderDecoder.ENCODED_LENGTH,
                            header.blockLength(), header.version());
                    assertThat(decoder.orderId()).isEqualTo(orderId);
                    assertThat(decoder.userId()).isEqualTo(request.userId());
                    assertThat(decoder.symbolId()).isEqualTo(1);
                    assertThat(decoder.price()).isEqualTo(request.price());
                    assertThat(decoder.quantity()).isEqualTo(request.quantity());
                    assertThat(decoder.clientOrderId()).isEqualTo(request.clientOrderId());
                }
                return null;
            }));
        }
        start.countDown();
        for (Future<?> future : futures) {
            future.get(30, TimeUnit.SECONDS);
        }
        pool.shutdownNow();
    }

    @Test
    void handlesOrderListQueryAndWritesResponse() {
        StubHandler handler = new StubHandler();
        EmbeddedChannel channel = channel(handler, 100);
        channel.writeInbound(Unpooled.wrappedBuffer(GatewayFrames.frame(
                GatewayFrames.TYPE_ORDER_LIST_QUERY,
                GatewayFrames.encodeOrderListQuery(10L, 1, 0, 0, 20, 123L))));

        assertThat(handler.queries).isEqualTo(1);
        assertThat(handler.lastQuery)
                .isEqualTo(new OrderQueryRequest(10L, 1, 0, 0, 20));

        ByteBuf frame = channel.readOutbound();
        assertThat(frame).isNotNull();
        int length = frame.readInt();
        short type = frame.readShort();
        assertThat(type).isEqualTo(GatewayFrames.TYPE_ORDER_LIST_RESPONSE);
        byte[] payload = new byte[length - 2];
        frame.readBytes(payload);
        UnsafeBuffer buffer = new UnsafeBuffer(payload);
        MessageHeaderDecoder header = new MessageHeaderDecoder().wrap(buffer, 0);
        assertThat(header.templateId()).isEqualTo(OrderListResponseDecoder.TEMPLATE_ID);
        OrderListResponseDecoder decoder = new OrderListResponseDecoder().wrap(
                buffer, MessageHeaderDecoder.ENCODED_LENGTH,
                header.blockLength(), header.version());
        assertThat(decoder.userId()).isEqualTo(10L);
        assertThat(decoder.symbolId()).isEqualTo(1L);
        assertThat(decoder.total()).isEqualTo(1L);
        assertThat(decoder.reason())
                .isEqualTo(com.exchange.transport.sbe.RejectReason.NONE);
        OrderListResponseDecoder.OrdersDecoder orders = decoder.orders();
        assertThat(orders.count()).isEqualTo(1);
        assertThat(orders.hasNext()).isTrue();
        orders.next();
        assertThat(orders.orderId()).isEqualTo(7L);
        assertThat(orders.userId()).isEqualTo(10L);
        assertThat(orders.status())
                .isEqualTo(com.exchange.transport.sbe.OrderStatus.PARTIALLY_FILLED);
        assertThat(orders.filledQuantity()).isEqualTo(2L);
        assertThat(orders.remainingQuantity()).isEqualTo(3L);
        channel.finish();
    }

    @Test
    void rejectsOrderListQueryWithInvalidLimit() {
        StubHandler handler = new StubHandler();
        EmbeddedChannel channel = channel(handler, 100);
        channel.writeInbound(Unpooled.wrappedBuffer(GatewayFrames.frame(
                GatewayFrames.TYPE_ORDER_LIST_QUERY,
                GatewayFrames.encodeOrderListQuery(10L, 1, 0, 0, 500, 123L))));

        assertThat(handler.queries).isZero();
        ByteBuf frame = channel.readOutbound();
        int length = frame.readInt();
        assertThat(frame.readShort()).isEqualTo(GatewayFrames.TYPE_ORDER_LIST_RESPONSE);
        byte[] payload = new byte[length - 2];
        frame.readBytes(payload);
        UnsafeBuffer buffer = new UnsafeBuffer(payload);
        MessageHeaderDecoder header = new MessageHeaderDecoder().wrap(buffer, 0);
        OrderListResponseDecoder decoder = new OrderListResponseDecoder().wrap(
                buffer, MessageHeaderDecoder.ENCODED_LENGTH,
                header.blockLength(), header.version());
        assertThat(decoder.reason())
                .isEqualTo(com.exchange.transport.sbe.RejectReason.INVALID_ORDER);
        assertThat(decoder.orders().count()).isZero();
        channel.finish();
    }

    @Test
    void rejectsOrderListQueryWithoutUserId() {
        StubHandler handler = new StubHandler();
        EmbeddedChannel channel = channel(handler, 100);
        channel.writeInbound(Unpooled.wrappedBuffer(GatewayFrames.frame(
                GatewayFrames.TYPE_ORDER_LIST_QUERY,
                GatewayFrames.encodeOrderListQuery(0L, 1, 0, 0, 20, 123L))));

        assertThat(handler.queries).isZero();
        ByteBuf frame = channel.readOutbound();
        int length = frame.readInt();
        assertThat(frame.readShort()).isEqualTo(GatewayFrames.TYPE_ORDER_LIST_RESPONSE);
        byte[] payload = new byte[length - 2];
        frame.readBytes(payload);
        UnsafeBuffer buffer = new UnsafeBuffer(payload);
        MessageHeaderDecoder header = new MessageHeaderDecoder().wrap(buffer, 0);
        OrderListResponseDecoder decoder = new OrderListResponseDecoder().wrap(
                buffer, MessageHeaderDecoder.ENCODED_LENGTH,
                header.blockLength(), header.version());
        assertThat(decoder.reason())
                .isEqualTo(com.exchange.transport.sbe.RejectReason.INVALID_ORDER);
        assertThat(decoder.orders().count()).isZero();
        channel.finish();
    }

    private record DecodedFrame(short type, long orderId, String clientOrderId) {
    }

    private static DecodedFrame parseFrame(ByteBuf frame) {
        int length = frame.readInt();
        short type = frame.readShort();
        byte[] payload = new byte[length - 2];
        frame.readBytes(payload);
        UnsafeBuffer buffer = new UnsafeBuffer(payload);
        MessageHeaderDecoder header = new MessageHeaderDecoder().wrap(buffer, 0);
        if (type == GatewayFrames.TYPE_ORDER_ACCEPTED) {
            OrderAcceptedDecoder decoder = new OrderAcceptedDecoder().wrap(
                    buffer, MessageHeaderDecoder.ENCODED_LENGTH, header.blockLength(), header.version());
            return new DecodedFrame(type, decoder.orderId(), decoder.clientOrderId());
        }
        if (type == GatewayFrames.TYPE_ORDER_REJECTED) {
            OrderRejectedDecoder decoder = new OrderRejectedDecoder().wrap(
                    buffer, MessageHeaderDecoder.ENCODED_LENGTH, header.blockLength(), header.version());
            return new DecodedFrame(type, decoder.orderId(), decoder.clientOrderId());
        }
        return new DecodedFrame(type, 0L, "");
    }
}
