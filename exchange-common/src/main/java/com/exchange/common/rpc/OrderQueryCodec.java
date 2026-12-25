package com.exchange.common.rpc;

import com.exchange.common.api.OrderQueryRequest;
import com.exchange.common.api.OrderQueryResult;
import com.exchange.common.api.OrderSummary;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.ArrayList;
import java.util.List;

/**
 * 当前委托查询的 Aeron 请求/应答编解码（大端定长二进制）。
 *
 * <p>查询流为只读旁路：Gateway/Admin 发布 {@code OrderQueryRequest} 到 Order 的查询流，
 * Order 查询线程读取各 Slot 的实时索引后把结果发布到应答流，不经过 WAL 和撮合 lane。</p>
 */
public final class OrderQueryCodec {

    /** 请求魔数 "OQRS"。 */
    public static final int MAGIC_REQUEST = 0x4F515253;
    /** 应答魔数 "OQRP"。 */
    public static final int MAGIC_RESPONSE = 0x4F515250;
    public static final short VERSION = 1;

    /** 默认 Order 当前委托查询请求流。 */
    public static final int DEFAULT_QUERY_STREAM = 1_500;
    /** 默认 Order 当前委托查询应答流。 */
    public static final int DEFAULT_REPLY_STREAM = 1_501;

    private static final int REQUEST_LENGTH =
            Integer.BYTES + Short.BYTES + Byte.BYTES + Long.BYTES + Long.BYTES
                    + Integer.BYTES * 4 + Long.BYTES;
    // magic(4) + version(2) + scope(1) + correlationId(8) + userId(8) + symbolId(4)
    // + statusMask(4) + offset(4) + limit(4) + timestamp(8)
    private static final int REQUEST_BODY_LENGTH = REQUEST_LENGTH;
    private static final int RESPONSE_HEADER_LENGTH =
            Integer.BYTES + Short.BYTES + Long.BYTES + Integer.BYTES + Integer.BYTES;
    // magic(4) + version(2) + correlationId(8) + total(4) + count(4)
    private static final int ORDER_LENGTH =
            Long.BYTES + Long.BYTES + Integer.BYTES + 1
                    + Long.BYTES * 4 + 1 + Long.BYTES;

    /** 查询来源：前端用户查询与后台查询走不同的 Order 索引路径。 */
    public enum Scope {
        /** 前端用户查询：只能从 ordersByUser 过滤本人委托。 */
        USER((byte) 0),
        /** 后台查询：按交易对从 ordersBySymbol 过滤，带 userId 时可改走较小的索引集合。 */
        ADMIN((byte) 1);

        private final byte code;

        Scope(byte code) {
            this.code = code;
        }

        public byte code() {
            return code;
        }

        public static Scope of(byte code) {
            return switch (code) {
                case 0 -> USER;
                case 1 -> ADMIN;
                default -> throw new IllegalArgumentException("unknown order query scope: " + code);
            };
        }
    }

    private OrderQueryCodec() {
    }

    /** 解码后的查询请求。 */
    public record Request(long correlationId, Scope scope, OrderQueryRequest query) {
    }

    /** 解码后的查询应答。 */
    public record Response(long correlationId, OrderQueryResult result) {
    }

    public static byte[] encodeRequest(
            long correlationId, Scope scope, OrderQueryRequest request) {
        if (scope == null) {
            throw new IllegalArgumentException("scope must not be null");
        }
        ByteBuffer buffer = ByteBuffer.allocate(REQUEST_BODY_LENGTH).order(ByteOrder.BIG_ENDIAN);
        buffer.putInt(MAGIC_REQUEST);
        buffer.putShort(VERSION);
        buffer.put(scope.code());
        buffer.putLong(correlationId);
        buffer.putLong(request.userId());
        buffer.putInt(request.symbolId());
        buffer.putInt(request.statusMask());
        buffer.putInt(request.offset());
        buffer.putInt(request.limit());
        buffer.putLong(System.currentTimeMillis());
        return buffer.array();
    }

    public static Request decodeRequest(byte[] payload) {
        if (payload == null || payload.length < REQUEST_BODY_LENGTH) {
            throw new IllegalArgumentException("order query request too short");
        }
        ByteBuffer buffer = ByteBuffer.wrap(payload).order(ByteOrder.BIG_ENDIAN);
        int magic = buffer.getInt();
        if (magic != MAGIC_REQUEST) {
            throw new IllegalArgumentException("bad order query request magic: " + magic);
        }
        short version = buffer.getShort();
        if (version != VERSION) {
            throw new IllegalArgumentException("unsupported order query version: " + version);
        }
        Scope scope = Scope.of(buffer.get());
        long correlationId = buffer.getLong();
        long userId = buffer.getLong();
        int symbolId = buffer.getInt();
        int statusMask = buffer.getInt();
        int offset = buffer.getInt();
        int limit = buffer.getInt();
        buffer.getLong(); // timestamp
        return new Request(
                correlationId,
                scope,
                new OrderQueryRequest(userId, symbolId, statusMask, offset, limit));
    }

    public static byte[] encodeResponse(long correlationId, OrderQueryResult result) {
        List<OrderSummary> orders = result.orders();
        int length = RESPONSE_HEADER_LENGTH + orders.size() * ORDER_LENGTH;
        ByteBuffer buffer = ByteBuffer.allocate(length).order(ByteOrder.BIG_ENDIAN);
        buffer.putInt(MAGIC_RESPONSE);
        buffer.putShort(VERSION);
        buffer.putLong(correlationId);
        buffer.putInt(result.total());
        buffer.putInt(orders.size());
        for (OrderSummary order : orders) {
            buffer.putLong(order.orderId());
            buffer.putLong(order.userId());
            buffer.putInt(order.symbolId());
            buffer.put(order.side());
            buffer.putLong(order.price());
            buffer.putLong(order.quantity());
            buffer.putLong(order.filledQuantity());
            buffer.putLong(order.remainingQuantity());
            buffer.put(order.status());
            buffer.putLong(order.createdAtMicros());
        }
        return buffer.array();
    }

    public static Response decodeResponse(byte[] payload) {
        if (payload == null || payload.length < RESPONSE_HEADER_LENGTH) {
            throw new IllegalArgumentException("order query response too short");
        }
        ByteBuffer buffer = ByteBuffer.wrap(payload).order(ByteOrder.BIG_ENDIAN);
        int magic = buffer.getInt();
        if (magic != MAGIC_RESPONSE) {
            throw new IllegalArgumentException("bad order query response magic: " + magic);
        }
        short version = buffer.getShort();
        if (version != VERSION) {
            throw new IllegalArgumentException("unsupported order query version: " + version);
        }
        long correlationId = buffer.getLong();
        int total = buffer.getInt();
        int count = buffer.getInt();
        if (count < 0 || count > OrderQueryRequest.MAX_LIMIT) {
            throw new IllegalArgumentException("invalid order query response count: " + count);
        }
        if (buffer.remaining() < count * ORDER_LENGTH) {
            throw new IllegalArgumentException("truncated order query response");
        }
        List<OrderSummary> orders = new ArrayList<>(count);
        for (int i = 0; i < count; i++) {
            long orderId = buffer.getLong();
            long userId = buffer.getLong();
            int symbolId = buffer.getInt();
            byte side = buffer.get();
            long price = buffer.getLong();
            long quantity = buffer.getLong();
            long filledQuantity = buffer.getLong();
            long remainingQuantity = buffer.getLong();
            byte status = buffer.get();
            long createdAtMicros = buffer.getLong();
            orders.add(new OrderSummary(
                    orderId, userId, symbolId, side, price, quantity,
                    filledQuantity, remainingQuantity, status, createdAtMicros));
        }
        return new Response(correlationId, new OrderQueryResult(orders, total));
    }
}
