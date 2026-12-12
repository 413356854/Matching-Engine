package com.exchange.gateway.net;

import com.exchange.common.api.OrderRequest;
import com.exchange.common.api.OrderResult;
import com.exchange.common.api.TradeFill;
import com.exchange.transport.sbe.MessageHeaderEncoder;
import com.exchange.transport.sbe.NewOrderEncoder;
import com.exchange.transport.sbe.OrderAcceptedEncoder;
import com.exchange.transport.sbe.OrderRejectedEncoder;
import com.exchange.transport.sbe.OrderType;
import com.exchange.transport.sbe.RejectReason;
import com.exchange.transport.sbe.Side;
import com.exchange.transport.sbe.TradeEncoder;
import java.nio.ByteBuffer;
import java.util.Arrays;
import org.agrona.concurrent.UnsafeBuffer;

/**
 * TCP frame protocol: {@code [length:int][type:short][sbe payload]}, length covers type+payload.
 * Types: 1=NewOrder, 2=CancelOrder, 4=OrderAccepted, 5=OrderRejected, 6=OrderUpdate, 7=Trade.
 */
public final class GatewayFrames {

    public static final int MAX_FRAME_BYTES = 1 * 1024 * 1024;
    public static final short TYPE_NEW_ORDER = 1;
    public static final short TYPE_CANCEL_ORDER = 2;
    public static final short TYPE_ORDER_ACCEPTED = 4;
    public static final short TYPE_ORDER_REJECTED = 5;
    public static final short TYPE_ORDER_UPDATE = 6;
    public static final short TYPE_TRADE = 7;

    private static final MessageHeaderEncoder HEADER = new MessageHeaderEncoder();

    private GatewayFrames() {
    }

    public static byte[] frame(short type, byte[] sbePayload) {
        ByteBuffer buffer = ByteBuffer.allocate(6 + sbePayload.length);
        buffer.putInt(2 + sbePayload.length);
        buffer.putShort(type);
        buffer.put(sbePayload);
        return buffer.array();
    }

    public static byte[] encodeNewOrder(OrderRequest request) {
        byte[] out = new byte[256];
        UnsafeBuffer buffer = new UnsafeBuffer(out);
        NewOrderEncoder encoder = new NewOrderEncoder().wrapAndApplyHeader(buffer, 0, HEADER);
        encoder.orderId(request.orderId())
                .accountId(request.accountId())
                .symbolId(request.symbolId())
                .side(Side.get(request.side()))
                .orderType(OrderType.get(request.orderType()))
                .price(request.price())
                .quantity(request.quantity())
                .timestamp(request.timestamp())
                .clientOrderId(request.clientOrderId() == null ? "" : request.clientOrderId());
        return Arrays.copyOf(out, MessageHeaderEncoder.ENCODED_LENGTH + encoder.encodedLength());
    }

    public static byte[] encodeCancel(
            long orderId, long accountId, int symbolId, String clientOrderId, long timestamp) {
        byte[] out = new byte[128];
        UnsafeBuffer buffer = new UnsafeBuffer(out);
        com.exchange.transport.sbe.CancelOrderEncoder encoder =
                new com.exchange.transport.sbe.CancelOrderEncoder().wrapAndApplyHeader(buffer, 0, HEADER);
        encoder.orderId(orderId)
                .accountId(accountId)
                .symbolId(symbolId)
                .timestamp(timestamp)
                .clientOrderId(clientOrderId == null ? "" : clientOrderId);
        return Arrays.copyOf(out, MessageHeaderEncoder.ENCODED_LENGTH + encoder.encodedLength());
    }

    public static byte[] encodeAccepted(OrderResult result) {
        byte[] out = new byte[128];
        UnsafeBuffer buffer = new UnsafeBuffer(out);
        OrderAcceptedEncoder encoder = new OrderAcceptedEncoder().wrapAndApplyHeader(buffer, 0, HEADER);
        encoder.orderId(result.orderId())
                .accountId(result.accountId())
                .symbolId(result.symbolId())
                .side(Side.get(result.side()))
                .orderType(OrderType.LIMIT)
                .price(result.price())
                .quantity(result.quantity())
                .timestamp(System.currentTimeMillis());
        return Arrays.copyOf(out, MessageHeaderEncoder.ENCODED_LENGTH + encoder.encodedLength());
    }

    public static byte[] encodeRejected(OrderResult result) {
        byte[] out = new byte[96];
        UnsafeBuffer buffer = new UnsafeBuffer(out);
        OrderRejectedEncoder encoder = new OrderRejectedEncoder().wrapAndApplyHeader(buffer, 0, HEADER);
        encoder.orderId(result.orderId())
                .accountId(result.accountId())
                .symbolId(result.symbolId())
                .reason(RejectReason.get((short) result.reason()))
                .timestamp(System.currentTimeMillis());
        return Arrays.copyOf(out, MessageHeaderEncoder.ENCODED_LENGTH + encoder.encodedLength());
    }

    public static byte[] encodeTrade(TradeFill fill) {
        byte[] out = new byte[128];
        UnsafeBuffer buffer = new UnsafeBuffer(out);
        TradeEncoder encoder = new TradeEncoder().wrapAndApplyHeader(buffer, 0, HEADER);
        encoder.tradeId(fill.tradeId())
                .symbolId(fill.symbolId())
                .price(fill.price())
                .quantity(fill.quantity())
                .takerOrderId(fill.takerOrderId())
                .makerOrderId(fill.makerOrderId())
                .takerSide(Side.get(fill.takerSide()))
                .timestamp(System.currentTimeMillis());
        return Arrays.copyOf(out, MessageHeaderEncoder.ENCODED_LENGTH + encoder.encodedLength());
    }

    public static byte[] encodeOrderUpdate(OrderResult result) {
        byte[] out = new byte[128];
        UnsafeBuffer buffer = new UnsafeBuffer(out);
        com.exchange.transport.sbe.OrderUpdateEncoder encoder =
                new com.exchange.transport.sbe.OrderUpdateEncoder().wrapAndApplyHeader(buffer, 0, HEADER);
        encoder.orderId(result.orderId())
                .accountId(result.accountId())
                .symbolId(result.symbolId())
                .status(com.exchange.transport.sbe.OrderStatus.get(result.status()))
                .filledQuantity(result.filledQuantity())
                .remainingQuantity(result.remainingQuantity())
                .price(result.price())
                .timestamp(System.currentTimeMillis());
        return Arrays.copyOf(out, MessageHeaderEncoder.ENCODED_LENGTH + encoder.encodedLength());
    }
}