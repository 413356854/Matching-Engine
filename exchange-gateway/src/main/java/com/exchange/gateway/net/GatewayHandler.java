package com.exchange.gateway.net;

import com.exchange.common.api.OrderQueryRequest;
import com.exchange.common.api.OrderQueryResult;
import com.exchange.common.api.OrderRequest;
import com.exchange.common.metrics.CoreMetrics;
import com.exchange.common.api.OrderResult;
import com.exchange.common.market.RejectReason;
import com.exchange.common.time.HighResClock;
import com.exchange.gateway.order.GatewayOrderHandler;
import com.exchange.gateway.order.OrderRequestPool;
import com.exchange.transport.sbe.CancelOrderDecoder;
import com.exchange.transport.sbe.MessageHeaderDecoder;
import com.exchange.transport.sbe.NewOrderDecoder;
import com.exchange.transport.sbe.OrderListQueryDecoder;
import io.netty.buffer.ByteBuf;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.SimpleChannelInboundHandler;
import org.agrona.concurrent.UnsafeBuffer;

/** Decodes gateway frames/SBE, calls the order service port and writes SBE responses. */
final class GatewayHandler extends SimpleChannelInboundHandler<ByteBuf> {

    private final GatewayOrderHandler orderHandler;
    private final int maxRequestsPerSecond;
    private long windowStartNanos = System.nanoTime();
    private int windowRequests;

    GatewayHandler(GatewayOrderHandler orderHandler, int maxRequestsPerSecond) {
        this.orderHandler = orderHandler;
        this.maxRequestsPerSecond = maxRequestsPerSecond;
    }

    @Override
    protected void channelRead0(ChannelHandlerContext context, ByteBuf frame) {
        CoreMetrics.gatewayRequest();
        // 下单延迟起点：请求到达 Gateway 的高精度单调时间戳（覆盖客户端传入值，复用 timestamp 字段）。
        long ingressNanos = HighResClock.monotonicNanos();
        long ingressTimestamp = HighResClock.tagMonotonicNanos(ingressNanos);
        if (frame.readableBytes() < 2) {
            context.close();
            return;
        }
        short type = frame.readShort();
        byte[] payload = new byte[frame.readableBytes()];
        frame.readBytes(payload);
        if (!allowRequest()) {
            CoreMetrics.gatewayReject();
            if (type == GatewayFrames.TYPE_ORDER_LIST_QUERY) {
                writeOrderListResponse(context, OrderQueryResult.empty(),
                        0L, 0, RejectReason.QUEUE_FULL.code());
            } else {
                writeOrderRejected(context, 0L, 0L, 0, RejectReason.QUEUE_FULL.code(),
                        clientOrderIdOf(type, payload));
            }
            return;
        }
        try {
            switch (type) {
                case GatewayFrames.TYPE_NEW_ORDER ->
                        handleNewOrder(context, payload, ingressTimestamp);
                case GatewayFrames.TYPE_CANCEL_ORDER -> handleCancel(context, payload);
                case GatewayFrames.TYPE_ORDER_LIST_QUERY ->
                        handleOrderListQuery(context, payload);
                default -> context.close();
            }
        } catch (RuntimeException e) {
            CoreMetrics.gatewayReject();
            writeOrderRejected(context, 0L, 0L, 0, RejectReason.INVALID_ORDER.code(),
                    clientOrderIdOf(type, payload));
        }
    }

    /** 同步拒绝路径尽量从原始帧提取用户的 clientOrderId 回传；解析失败返回空串。 */
    private static String clientOrderIdOf(short type, byte[] payload) {
        try {
            if (payload == null || payload.length < MessageHeaderDecoder.ENCODED_LENGTH) {
                return "";
            }
            UnsafeBuffer buffer = new UnsafeBuffer(payload);
            MessageHeaderDecoder header = new MessageHeaderDecoder().wrap(buffer, 0);
            if (type == GatewayFrames.TYPE_NEW_ORDER
                    && header.templateId() == NewOrderDecoder.TEMPLATE_ID) {
                NewOrderDecoder decoder = new NewOrderDecoder().wrap(
                        buffer, MessageHeaderDecoder.ENCODED_LENGTH,
                        header.blockLength(), header.version());
                return decoder.clientOrderId();
            }
            if (type == GatewayFrames.TYPE_CANCEL_ORDER
                    && header.templateId() == CancelOrderDecoder.TEMPLATE_ID) {
                CancelOrderDecoder decoder = new CancelOrderDecoder().wrap(
                        buffer, MessageHeaderDecoder.ENCODED_LENGTH,
                        header.blockLength(), header.version());
                return decoder.clientOrderId();
            }
        } catch (RuntimeException ignored) {
            // 非法/截断帧不返回 clientOrderId
        }
        return "";
    }

    private void handleNewOrder(
            ChannelHandlerContext context, byte[] payload, long ingressTimestamp) {
        UnsafeBuffer buffer = new UnsafeBuffer(payload);
        MessageHeaderDecoder header = new MessageHeaderDecoder().wrap(buffer, 0);
        if (header.templateId() != NewOrderDecoder.TEMPLATE_ID) {
            writeOrderRejected(context, 0L, 0L, 0, RejectReason.INVALID_ORDER.code());
            return;
        }
        NewOrderDecoder decoder = new NewOrderDecoder().wrap(
                buffer, MessageHeaderDecoder.ENCODED_LENGTH, header.blockLength(), header.version());
        OrderRequest request = OrderRequestPool.acquire();
        // SBE varData clientOrderId 只能读取一次（读取会推进 decoder limit）。
        String clientOrderId = decoder.clientOrderId();
        // 请求端不允许指定 orderId：忽略 wire 字段，由 WAL 统一赋号。
        request.set(
                0L,
                decoder.userId(),
                (int) decoder.symbolId(),
                (byte) decoder.side().value(),
                (byte) decoder.orderType().value(),
                decoder.price(),
                decoder.quantity(),
                clientOrderId,
                ingressTimestamp,
                decoder.amount());
        // submit 完成后 request 会被实现方回收复用，回包所需字段（orderType/clientOrderId）
        // 须在 submit 前读取；Gateway 不再生成 orderId，同步响应只回传用户的 clientOrderId。
        byte orderType = request.orderType();
        OrderResult result = orderHandler.submit(request);
        writeResult(context, result, orderType, clientOrderId);
    }

    private void handleCancel(ChannelHandlerContext context, byte[] payload) {
        UnsafeBuffer buffer = new UnsafeBuffer(payload);
        MessageHeaderDecoder header = new MessageHeaderDecoder().wrap(buffer, 0);
        if (header.templateId() != CancelOrderDecoder.TEMPLATE_ID) {
            writeOrderRejected(context, 0L, 0L, 0, RejectReason.INVALID_ORDER.code());
            return;
        }
        CancelOrderDecoder decoder = new CancelOrderDecoder().wrap(
                buffer, MessageHeaderDecoder.ENCODED_LENGTH, header.blockLength(), header.version());
        String clientOrderId = decoder.clientOrderId();
        writeResult(context, orderHandler.cancel(
                decoder.orderId(), decoder.userId(), (int) decoder.symbolId()), (byte) 0,
                clientOrderId);
    }

    private void handleOrderListQuery(ChannelHandlerContext context, byte[] payload) {
        UnsafeBuffer buffer = new UnsafeBuffer(payload);
        MessageHeaderDecoder header = new MessageHeaderDecoder().wrap(buffer, 0);
        if (header.templateId() != OrderListQueryDecoder.TEMPLATE_ID) {
            writeOrderListResponse(context, OrderQueryResult.empty(),
                    0L, 0, RejectReason.INVALID_ORDER.code());
            return;
        }
        OrderListQueryDecoder decoder = new OrderListQueryDecoder().wrap(
                buffer, MessageHeaderDecoder.ENCODED_LENGTH, header.blockLength(), header.version());
        long userId = decoder.userId();
        int symbolId = (int) decoder.symbolId();
        int statusMask = (int) decoder.statusMask();
        int offset = (int) decoder.startOffset();
        int limit = (int) decoder.pageSize();
        if (userId <= 0L) {
            // 前端用户查询必须携带本人 userId，不允许按交易对扫描全市场委托。
            writeOrderListResponse(context, OrderQueryResult.empty(),
                    userId, symbolId, RejectReason.INVALID_ORDER.code());
            return;
        }
        OrderQueryRequest request;
        try {
            request = new OrderQueryRequest(userId, symbolId, statusMask, offset, limit);
        } catch (IllegalArgumentException e) {
            writeOrderListResponse(context, OrderQueryResult.empty(),
                    userId, symbolId, RejectReason.INVALID_ORDER.code());
            return;
        }
        OrderQueryResult result;
        try {
            result = orderHandler.query(request);
        } catch (RuntimeException e) {
            writeOrderListResponse(context, OrderQueryResult.empty(),
                    userId, symbolId, RejectReason.QUEUE_FULL.code());
            return;
        }
        writeOrderListResponse(context, result, userId, symbolId, RejectReason.NONE.code());
    }

    private void writeOrderListResponse(
            ChannelHandlerContext context,
            OrderQueryResult result,
            long userId,
            int symbolId,
            byte reason) {
        writeResponse(context, GatewayFrames.TYPE_ORDER_LIST_RESPONSE,
                GatewayFrames.encodeOrderListResponse(
                        result, userId, symbolId, reason, HighResClock.epochMicros()));
    }

    private void writeResult(ChannelHandlerContext context, OrderResult result, byte orderType) {
        writeResult(context, result, orderType, "");
    }

    private void writeResult(
            ChannelHandlerContext context, OrderResult result, byte orderType, String clientOrderId) {
        if (!result.accepted()) {
            writeOrderRejected(
                    context, result.orderId(), result.userId(), result.symbolId(), result.reason(),
                    clientOrderId);
            return;
        }
        // 请求端只等待入队受理；最终状态/成交由后续订单状态推送链路发送。
        // 同步响应回传用户 clientOrderId 用于对标，真实 orderId 由后续委托通知携带。
        writeResponse(context, GatewayFrames.TYPE_ORDER_ACCEPTED,
                GatewayFrames.encodeAccepted(result, orderType, clientOrderId));
    }

    private void writeOrderRejected(
            ChannelHandlerContext context, long orderId, long userId, int symbolId, byte reason) {
        writeOrderRejected(context, orderId, userId, symbolId, reason, "");
    }

    private void writeOrderRejected(
            ChannelHandlerContext context, long orderId, long userId, int symbolId, byte reason,
            String clientOrderId) {
        OrderResult rejected = new OrderResult(
                false, reason, orderId, userId, symbolId, (byte) 0, 0L, 0L, 0L, 0L, (byte) 4, java.util.List.of());
        writeResponse(context, GatewayFrames.TYPE_ORDER_REJECTED,
                GatewayFrames.encodeRejected(rejected, clientOrderId));
    }

    private static void writeResponse(ChannelHandlerContext context, short type, byte[] payload) {
        context.writeAndFlush(context.alloc().buffer(6 + payload.length)
                .writeInt(2 + payload.length)
                .writeShort(type)
                .writeBytes(payload));
    }

    private boolean allowRequest() {
        long now = System.nanoTime();
        if (now - windowStartNanos >= 1_000_000_000L) {
            windowStartNanos = now;
            windowRequests = 0;
        }
        windowRequests++;
        return windowRequests <= maxRequestsPerSecond;
    }
}
