package com.exchange.gateway.net;

import com.exchange.common.api.OrderQueryResult;
import com.exchange.common.api.OrderRequest;
import com.exchange.common.api.OrderResult;
import com.exchange.common.api.OrderSummary;
import com.exchange.common.api.TradeFill;
import com.exchange.common.time.HighResClock;
import com.exchange.transport.sbe.MessageHeaderEncoder;
import com.exchange.transport.sbe.NewOrderEncoder;
import com.exchange.transport.sbe.OrderAcceptedEncoder;
import com.exchange.transport.sbe.OrderListQueryEncoder;
import com.exchange.transport.sbe.OrderListResponseEncoder;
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
 * Types: 1=NewOrder, 2=CancelOrder, 4=OrderAccepted, 5=OrderRejected, 6=OrderUpdate, 7=Trade,
 * 8=OrderListQuery, 9=OrderListResponse.
 */
public final class GatewayFrames {

    public static final int MAX_FRAME_BYTES = 1 * 1024 * 1024;
    public static final short TYPE_NEW_ORDER = 1;
    public static final short TYPE_CANCEL_ORDER = 2;
    public static final short TYPE_ORDER_ACCEPTED = 4;
    public static final short TYPE_ORDER_REJECTED = 5;
    public static final short TYPE_ORDER_UPDATE = 6;
    public static final short TYPE_TRADE = 7;
    public static final short TYPE_ORDER_LIST_QUERY = 8;
    public static final short TYPE_ORDER_LIST_RESPONSE = 9;

    /**
     * 编码器不是线程安全的：Gateway 的多个 Netty worker 与压测客户端多线程都会调用
     * encodeXxx，必须按线程隔离，否则 header 会互相覆盖，服务端会解出损坏的委托字段。
     */
    private static final ThreadLocal<MessageHeaderEncoder> HEADER =
            ThreadLocal.withInitial(MessageHeaderEncoder::new);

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
        NewOrderEncoder encoder = new NewOrderEncoder().wrapAndApplyHeader(buffer, 0, HEADER.get());
        encoder.orderId(request.orderId())
                .userId(request.userId())
                .symbolId(request.symbolId())
                .side(Side.get(request.side()))
                .orderType(OrderType.get(request.orderType()))
                .price(request.price())
                .quantity(request.quantity())
                .timestamp(request.timestamp())
                .amount(request.amount())
                .clientOrderId(request.clientOrderId() == null ? "" : request.clientOrderId());
        return Arrays.copyOf(out, MessageHeaderEncoder.ENCODED_LENGTH + encoder.encodedLength());
    }

    public static byte[] encodeCancel(
            long orderId, long userId, int symbolId, String clientOrderId, long timestamp) {
        byte[] out = new byte[128];
        UnsafeBuffer buffer = new UnsafeBuffer(out);
        com.exchange.transport.sbe.CancelOrderEncoder encoder =
                new com.exchange.transport.sbe.CancelOrderEncoder().wrapAndApplyHeader(buffer, 0, HEADER.get());
        encoder.orderId(orderId)
                .userId(userId)
                .symbolId(symbolId)
                .timestamp(timestamp)
                .clientOrderId(clientOrderId == null ? "" : clientOrderId);
        return Arrays.copyOf(out, MessageHeaderEncoder.ENCODED_LENGTH + encoder.encodedLength());
    }

    public static byte[] encodeAccepted(OrderResult result) {
        return encodeAccepted(result, (byte) 0, "");
    }

    public static byte[] encodeAccepted(OrderResult result, byte orderType) {
        return encodeAccepted(result, orderType, "");
    }

    /**
     * 编码 ORDER_ACCEPTED：orderId 为系统占位（Gateway 不再生成，固定 0），
     * {@code clientOrderId} 原样回传用户在 NewOrder 中指定的值（未指定时为空串）。
     */
    public static byte[] encodeAccepted(OrderResult result, byte orderType, String clientOrderId) {
        String clientId = clientOrderId == null ? "" : clientOrderId;
        int capacity = MessageHeaderEncoder.ENCODED_LENGTH + OrderAcceptedEncoder.BLOCK_LENGTH
                + Short.BYTES + clientId.length() * 3;
        byte[] out = new byte[capacity];
        UnsafeBuffer buffer = new UnsafeBuffer(out);
        OrderAcceptedEncoder encoder = new OrderAcceptedEncoder().wrapAndApplyHeader(buffer, 0, HEADER.get());
        encoder.orderId(result.orderId())
                .userId(result.userId())
                .symbolId(result.symbolId())
                .side(Side.get(result.side()))
                .orderType(OrderType.get(orderType))
                .price(result.price())
                .quantity(result.quantity())
                .timestamp(HighResClock.epochMicros())
                .clientOrderId(clientId);
        return Arrays.copyOf(out, MessageHeaderEncoder.ENCODED_LENGTH + encoder.encodedLength());
    }

    public static byte[] encodeRejected(OrderResult result) {
        return encodeRejected(result, "");
    }

    /** 编码 ORDER_REJECTED：同步拒绝同样原样回传用户指定的 clientOrderId（未指定为空串）。 */
    public static byte[] encodeRejected(OrderResult result, String clientOrderId) {
        String clientId = clientOrderId == null ? "" : clientOrderId;
        int capacity = MessageHeaderEncoder.ENCODED_LENGTH + OrderRejectedEncoder.BLOCK_LENGTH
                + Short.BYTES + clientId.length() * 3;
        byte[] out = new byte[capacity];
        UnsafeBuffer buffer = new UnsafeBuffer(out);
        OrderRejectedEncoder encoder = new OrderRejectedEncoder().wrapAndApplyHeader(buffer, 0, HEADER.get());
        encoder.orderId(result.orderId())
                .userId(result.userId())
                .symbolId(result.symbolId())
                .reason(RejectReason.get((short) result.reason()))
                .timestamp(HighResClock.epochMicros())
                .clientOrderId(clientId);
        return Arrays.copyOf(out, MessageHeaderEncoder.ENCODED_LENGTH + encoder.encodedLength());
    }

    public static byte[] encodeTrade(TradeFill fill) {
        byte[] out = new byte[128];
        UnsafeBuffer buffer = new UnsafeBuffer(out);
        TradeEncoder encoder = new TradeEncoder().wrapAndApplyHeader(buffer, 0, HEADER.get());
        encoder.tradeId(fill.tradeId())
                .symbolId(fill.symbolId())
                .price(fill.price())
                .quantity(fill.quantity())
                .takerOrderId(fill.takerOrderId())
                .makerOrderId(fill.makerOrderId())
                .takerSide(Side.get(fill.takerSide()))
                .timestamp(HighResClock.epochMicros());
        return Arrays.copyOf(out, MessageHeaderEncoder.ENCODED_LENGTH + encoder.encodedLength());
    }

    public static byte[] encodeOrderListQuery(
            long userId, int symbolId, int statusMask, int offset, int limit, long timestamp) {
        byte[] out = new byte[128];
        UnsafeBuffer buffer = new UnsafeBuffer(out);
        OrderListQueryEncoder encoder =
                new OrderListQueryEncoder().wrapAndApplyHeader(buffer, 0, HEADER.get());
        encoder.userId(userId)
                .symbolId(symbolId)
                .statusMask(statusMask)
                .startOffset(offset)
                .pageSize(limit)
                .timestamp(timestamp);
        return Arrays.copyOf(out, MessageHeaderEncoder.ENCODED_LENGTH + encoder.encodedLength());
    }

    public static byte[] encodeOrderListResponse(
            OrderQueryResult result,
            long userId,
            int symbolId,
            byte reason,
            long timestamp) {
        int size = 256 + result.orders().size() * 64;
        byte[] out = new byte[size];
        UnsafeBuffer buffer = new UnsafeBuffer(out);
        OrderListResponseEncoder encoder =
                new OrderListResponseEncoder().wrapAndApplyHeader(buffer, 0, HEADER.get());
        encoder.userId(userId)
                .symbolId(symbolId)
                .total(result.total())
                .reason(RejectReason.get((short) reason))
                .timestamp(timestamp);
        OrderListResponseEncoder.OrdersEncoder orders =
                encoder.ordersCount(result.orders().size());
        for (OrderSummary order : result.orders()) {
            orders.next()
                    .orderId(order.orderId())
                    .userId(order.userId())
                    .symbolId(order.symbolId())
                    .side(Side.get(order.side()))
                    .status(com.exchange.transport.sbe.OrderStatus.get(order.status()))
                    .price(order.price())
                    .quantity(order.quantity())
                    .filledQuantity(order.filledQuantity())
                    .remainingQuantity(order.remainingQuantity())
                    .createdAtMicros(order.createdAtMicros());
        }
        return Arrays.copyOf(out, MessageHeaderEncoder.ENCODED_LENGTH + encoder.encodedLength());
    }

    public static byte[] encodeOrderUpdate(OrderResult result) {
        byte[] out = new byte[128];
        UnsafeBuffer buffer = new UnsafeBuffer(out);
        com.exchange.transport.sbe.OrderUpdateEncoder encoder =
                new com.exchange.transport.sbe.OrderUpdateEncoder().wrapAndApplyHeader(buffer, 0, HEADER.get());
        encoder.orderId(result.orderId())
                .userId(result.userId())
                .symbolId(result.symbolId())
                .status(com.exchange.transport.sbe.OrderStatus.get(result.status()))
                .filledQuantity(result.filledQuantity())
                .remainingQuantity(result.remainingQuantity())
                .price(result.price())
                .timestamp(HighResClock.epochMicros());
        return Arrays.copyOf(out, MessageHeaderEncoder.ENCODED_LENGTH + encoder.encodedLength());
    }
}
