package com.exchange.gateway.net;

import com.exchange.common.api.OrderRequest;
import com.exchange.common.metrics.CoreMetrics;
import com.exchange.common.api.OrderResult;
import com.exchange.common.market.RejectReason;
import com.exchange.gateway.order.GatewayOrderHandler;
import com.exchange.transport.sbe.CancelOrderDecoder;
import com.exchange.transport.sbe.MessageHeaderDecoder;
import com.exchange.transport.sbe.NewOrderDecoder;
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
        if (frame.readableBytes() < 2) {
            context.close();
            return;
        }
        short type = frame.readShort();
        byte[] payload = new byte[frame.readableBytes()];
        frame.readBytes(payload);
        if (!allowRequest()) {
            CoreMetrics.gatewayReject();
            writeOrderRejected(context, 0L, 0L, 0, RejectReason.QUEUE_FULL.code());
            return;
        }
        try {
            switch (type) {
                case GatewayFrames.TYPE_NEW_ORDER -> handleNewOrder(context, payload);
                case GatewayFrames.TYPE_CANCEL_ORDER -> handleCancel(context, payload);
                default -> context.close();
            }
        } catch (RuntimeException e) {
            CoreMetrics.gatewayReject();
            writeOrderRejected(context, 0L, 0L, 0, RejectReason.INVALID_ORDER.code());
        }
    }

    private void handleNewOrder(ChannelHandlerContext context, byte[] payload) {
        UnsafeBuffer buffer = new UnsafeBuffer(payload);
        MessageHeaderDecoder header = new MessageHeaderDecoder().wrap(buffer, 0);
        if (header.templateId() != NewOrderDecoder.TEMPLATE_ID) {
            writeOrderRejected(context, 0L, 0L, 0, RejectReason.INVALID_ORDER.code());
            return;
        }
        NewOrderDecoder decoder = new NewOrderDecoder().wrap(
                buffer, MessageHeaderDecoder.ENCODED_LENGTH, header.blockLength(), header.version());
        OrderRequest request = new OrderRequest(
                decoder.orderId(),
                decoder.accountId(),
                (int) decoder.symbolId(),
                (byte) decoder.side().value(),
                (byte) decoder.orderType().value(),
                decoder.price(),
                decoder.quantity(),
                decoder.clientOrderId(),
                decoder.timestamp());
        writeResult(context, orderHandler.submit(request));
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
        writeResult(context, orderHandler.cancel(decoder.orderId(), decoder.accountId(), (int) decoder.symbolId()));
    }

    private void writeResult(ChannelHandlerContext context, OrderResult result) {
        if (!result.accepted()) {
            writeOrderRejected(
                    context, result.orderId(), result.accountId(), result.symbolId(), result.reason());
            return;
        }
        writeResponse(context, GatewayFrames.TYPE_ORDER_ACCEPTED, GatewayFrames.encodeAccepted(result));
        for (com.exchange.common.api.TradeFill trade : result.trades()) {
            writeResponse(context, GatewayFrames.TYPE_TRADE, GatewayFrames.encodeTrade(trade));
        }
        writeResponse(context, GatewayFrames.TYPE_ORDER_UPDATE, GatewayFrames.encodeOrderUpdate(result));
    }

    private void writeOrderRejected(
            ChannelHandlerContext context, long orderId, long accountId, int symbolId, byte reason) {
        OrderResult rejected = new OrderResult(
                false, reason, orderId, accountId, symbolId, (byte) 0, 0L, 0L, 0L, 0L, (byte) 4, java.util.List.of());
        writeResponse(context, GatewayFrames.TYPE_ORDER_REJECTED, GatewayFrames.encodeRejected(rejected));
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