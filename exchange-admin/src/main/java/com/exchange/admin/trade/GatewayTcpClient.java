package com.exchange.admin.trade;

import com.exchange.transport.sbe.CancelOrderEncoder;
import com.exchange.transport.sbe.MessageHeaderDecoder;
import com.exchange.transport.sbe.MessageHeaderEncoder;
import com.exchange.transport.sbe.NewOrderEncoder;
import com.exchange.transport.sbe.OrderAcceptedDecoder;
import com.exchange.transport.sbe.OrderRejectedDecoder;
import com.exchange.transport.sbe.OrderType;
import com.exchange.transport.sbe.RejectReason;
import com.exchange.transport.sbe.Side;
import java.io.DataInputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.net.SocketTimeoutException;
import java.nio.ByteBuffer;
import java.util.Arrays;
import org.agrona.concurrent.UnsafeBuffer;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

/**
 * 浏览器交易页的 TCP 下单桥接：把 HTTP JSON 请求编码成 Gateway 的
 * {@code [length:int][type:short][SBE payload]} 帧（与 {@code GatewayFrames} 一致），
 * 同步读取 Gateway 的 {@code OrderAccepted / OrderRejected} 回应。
 *
 * <p>每次请求建立一条短连接；Gateway 与 Order/Account 的核心路径保持原样，浏览器侧只负责
 * 兼容层的 HTTP 调用。Aeron/WAL 背压仍由 Gateway 自己处理。</p>
 */
@Component
public class GatewayTcpClient implements GatewayOrderClient {

    static final short TYPE_NEW_ORDER = 1;
    static final short TYPE_CANCEL_ORDER = 2;
    static final short TYPE_ORDER_ACCEPTED = 4;
    static final short TYPE_ORDER_REJECTED = 5;
    static final int MAX_FRAME_BYTES = 1 * 1024 * 1024;

    private final String host;
    private final int port;
    private final int timeoutMillis;

    public GatewayTcpClient(
            @Value("${exchange.admin.gateway.host:127.0.0.1}") String host,
            @Value("${exchange.admin.gateway.port:9090}") int port,
            @Value("${exchange.admin.gateway.timeout-ms:3000}") int timeoutMillis) {
        if (port <= 0 || port > 65_535) {
            throw new IllegalArgumentException("invalid gateway port: " + port);
        }
        this.host = host == null || host.isBlank() ? "127.0.0.1" : host.trim();
        this.port = port;
        this.timeoutMillis = Math.max(1, timeoutMillis);
    }

    @Override
    public Ack submitOrder(
            long userId,
            int symbolId,
            byte side,
            byte orderType,
            long price,
            long quantity,
            long amount,
            String clientOrderId) {
        byte[] payload = encodeNewOrder(
                userId, symbolId, side, orderType, price, quantity, amount, clientOrderId);
        return roundTrip(TYPE_NEW_ORDER, payload);
    }

    @Override
    public Ack cancelOrder(long orderId, long userId, int symbolId, String clientOrderId) {
        byte[] payload = encodeCancel(orderId, userId, symbolId, clientOrderId);
        return roundTrip(TYPE_CANCEL_ORDER, payload);
    }

    private Ack roundTrip(short requestType, byte[] payload) {
        byte[] frame = frame(requestType, payload);
        try (Socket socket = new Socket()) {
            socket.connect(new InetSocketAddress(host, port), timeoutMillis);
            socket.setSoTimeout(timeoutMillis);
            socket.setTcpNoDelay(true);
            OutputStream out = socket.getOutputStream();
            out.write(frame);
            out.flush();

            DataInputStream in = new DataInputStream(socket.getInputStream());
            int length;
            short type;
            byte[] responsePayload;
            try {
                length = in.readInt();
                if (length < 2 || length > MAX_FRAME_BYTES) {
                    throw new TradeGatewayUnavailableException(
                            "GATEWAY_PROTOCOL_ERROR",
                            "Gateway 返回非法帧长度: " + length);
                }
                type = in.readShort();
                responsePayload = new byte[length - 2];
                in.readFully(responsePayload);
            } catch (SocketTimeoutException e) {
                throw new TradeGatewayUnavailableException(
                        "GATEWAY_TIMEOUT", "Gateway TCP 响应超时（" + timeoutMillis + "ms）", e);
            }
            return decodeResponse(type, responsePayload);
        } catch (TradeGatewayUnavailableException e) {
            throw e;
        } catch (SocketTimeoutException e) {
            throw new TradeGatewayUnavailableException(
                    "GATEWAY_TIMEOUT", "Gateway TCP 连接超时（" + host + ":" + port + "）", e);
        } catch (IOException e) {
            throw new TradeGatewayUnavailableException(
                    "GATEWAY_UNAVAILABLE",
                    "无法连接 Gateway TCP（" + host + ":" + port + "）：" + e.getMessage(), e);
        }
    }

    static Ack decodeResponse(short type, byte[] payload) {
        UnsafeBuffer buffer = new UnsafeBuffer(payload);
        MessageHeaderDecoder header = new MessageHeaderDecoder().wrap(buffer, 0);
        if (type == TYPE_ORDER_ACCEPTED) {
            if (header.templateId() != OrderAcceptedDecoder.TEMPLATE_ID) {
                throw new TradeGatewayUnavailableException(
                        "GATEWAY_PROTOCOL_ERROR", "Gateway 回应模板不匹配: " + header.templateId());
            }
            OrderAcceptedDecoder decoder = new OrderAcceptedDecoder().wrap(
                    buffer, MessageHeaderDecoder.ENCODED_LENGTH,
                    header.blockLength(), header.version());
            String clientOrderId = readClientOrderId(
                    payload, header.blockLength(), decoder::clientOrderId);
            return Ack.accepted(decoder.orderId(), clientOrderId);
        }
        if (type == TYPE_ORDER_REJECTED) {
            if (header.templateId() != OrderRejectedDecoder.TEMPLATE_ID) {
                throw new TradeGatewayUnavailableException(
                        "GATEWAY_PROTOCOL_ERROR", "Gateway 拒绝帧模板不匹配: " + header.templateId());
            }
            OrderRejectedDecoder decoder = new OrderRejectedDecoder().wrap(
                    buffer, MessageHeaderDecoder.ENCODED_LENGTH,
                    header.blockLength(), header.version());
            RejectReason reason = RejectReason.get((short) decoder.reason().value());
            String reasonName = reason == RejectReason.NULL_VAL ? "INVALID_ORDER" : reason.name();
            String clientOrderId = readClientOrderId(
                    payload, header.blockLength(), decoder::clientOrderId);
            return Ack.rejected(reasonName, decoder.orderId(), clientOrderId);
        }
        throw new TradeGatewayUnavailableException(
                "GATEWAY_PROTOCOL_ERROR", "Gateway 返回未知帧类型: " + type);
    }

    /**
     * 兼容旧版 Gateway 帧（固定字段后无 varData）：仅当定长块之后存在 uint16 长度前缀时读取
     * clientOrderId，否则返回空串。
     */
    private static String readClientOrderId(
            byte[] payload, int blockLength, java.util.function.Supplier<String> reader) {
        int varDataOffset = MessageHeaderDecoder.ENCODED_LENGTH + blockLength;
        if (payload.length < varDataOffset + Short.BYTES) {
            return "";
        }
        return reader.get();
    }

    static byte[] encodeNewOrder(
            long userId,
            int symbolId,
            byte side,
            byte orderType,
            long price,
            long quantity,
            long amount,
            String clientOrderId) {
        byte[] out = new byte[256];
        UnsafeBuffer buffer = new UnsafeBuffer(out);
        MessageHeaderEncoder header = new MessageHeaderEncoder();
        NewOrderEncoder encoder = new NewOrderEncoder().wrapAndApplyHeader(buffer, 0, header);
        encoder.orderId(0L)
                .userId(userId)
                .symbolId(symbolId)
                .side(Side.get(side))
                .orderType(orderType == 1 ? OrderType.MARKET : OrderType.LIMIT)
                .price(price)
                .quantity(quantity)
                .timestamp(System.currentTimeMillis())
                .amount(amount)
                .clientOrderId(clientOrderId == null ? "" : clientOrderId);
        return Arrays.copyOf(
                out, MessageHeaderEncoder.ENCODED_LENGTH + encoder.encodedLength());
    }

    static byte[] encodeCancel(
            long orderId, long userId, int symbolId, String clientOrderId) {
        byte[] out = new byte[128];
        UnsafeBuffer buffer = new UnsafeBuffer(out);
        MessageHeaderEncoder header = new MessageHeaderEncoder();
        CancelOrderEncoder encoder =
                new CancelOrderEncoder().wrapAndApplyHeader(buffer, 0, header);
        encoder.orderId(orderId)
                .userId(userId)
                .symbolId(symbolId)
                .timestamp(System.currentTimeMillis())
                .clientOrderId(clientOrderId == null ? "" : clientOrderId);
        return Arrays.copyOf(
                out, MessageHeaderEncoder.ENCODED_LENGTH + encoder.encodedLength());
    }

    static byte[] frame(short type, byte[] payload) {
        ByteBuffer buffer = ByteBuffer.allocate(6 + payload.length);
        buffer.putInt(2 + payload.length);
        buffer.putShort(type);
        buffer.put(payload);
        return buffer.array();
    }
}
