package com.exchange.common.rpc;

import com.exchange.common.api.OrderRequest;
import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;

/**
 * Order 链路消息编解码：Order Submit WAL 队列（{@code 3000}）、Order Freeze-Ack WAL 队列
 * （{@code 3001}）与 Order Slot 入口队列（{@code 1000 + slot}）共用同一套消息格式。
 *
 * <p>消息先写到两条 Order WAL 入口队列之一，由 WAL 模块落盘后按 {@code slot(pairId)}（即 symbolId）
 * 分发到对应 Order Slot 入口队列，因此所有 Order 消息都携带交易对（symbolId）：</p>
 * <ul>
 *   <li>Gateway → Order（Order Submit WAL 3000）：{@code NEW_ORDER}、{@code CANCEL}
 *       （带 correlationId，
 *       Order 处理完把结果发到该 Slot 的结果流 {@code 1100 + slot}）；</li>
 *   <li>Account Slot → Order（Order Freeze-Ack WAL 3001）：{@code FREEZE_ACK}。</li>
 * </ul>
 *
 * <p>结算/解冻是冻结成功后的必然结果，Account 执行后不再回执，也不写 Order Submit WAL；
 * 类型值 4/5（原 {@code SETTLE_ACK}/{@code RELEASE_ACK}）已删除并保留不复用。</p>
 *
 * <p>消息第一字节是类型，随后是定长字段；clientOrderId 用 {@code writeUTF}。</p>
 *
 * <p><b>轻量路由头：</b>三种消息的前 {@value #ROUTING_HEADER_LENGTH} 字节布局一致：
 * 偏移 {@value #ROUTING_TYPE_OFFSET} 为类型字节；偏移 {@value #ROUTING_SYMBOL_ID_OFFSET}
 * 起的 4 字节大端 int 为 symbolId（pairId）。WAL 分发只需要这两个字段，可用
 * {@link #type(byte[])} / {@link #symbolId(byte[])} 读取，无需解析后续字段、构造消息对象或
 * 解码 clientOrderId；Order Slot 批次入口由 {@link OrderSlotBatchCodec#decodeMessages(byte[])}
 * 按批次一次性调用 {@link #decode(byte[], int, int)} 解码全部入口消息对象。
 * 若调整字段顺序或改用可变长字段，必须同步修改这些偏移并更新编码测试。</p>
 */
public final class OrderIngressCodec {

    /** Gateway → Order：新建委托（correlationId 用于把结果送回该 Gateway 请求）。 */
    public static final byte TYPE_NEW_ORDER = 1;
    /** Gateway → Order：撤单。 */
    public static final byte TYPE_CANCEL = 2;
    /** Account → Order：冻结回执。 */
    public static final byte TYPE_FREEZE_ACK = 3;
    // 类型值 4（原 SETTLE_ACK）和 5（原 RELEASE_ACK）已删除，保留不复用。

    /** 路由头中类型字节的偏移。 */
    public static final int ROUTING_TYPE_OFFSET = 0;
    /**
     * 路由头中 symbolId（pairId）的偏移：类型(1) + correlationId/orderId/freezeId 等
     * 三个 long(24) = 25。三种消息的 symbolId 恰好都位于该固定偏移（大端 int）。
     */
    public static final int ROUTING_SYMBOL_ID_OFFSET = 1 + Long.BYTES * 3;
    /** 轻量路由头总长度：类型(1) + 三个 long(24) + symbolId int(4) = 29 字节。 */
    public static final int ROUTING_HEADER_LENGTH =
            ROUTING_SYMBOL_ID_OFFSET + Integer.BYTES;

    /** Order 入口消息（sealed，便于 Worker 用 pattern switch 分派）。 */
    public sealed interface Message
            permits NewOrder, Cancel, FreezeAck {
    }

    /** 新单：{@code correlationId} 由 Gateway 生成，结果按原值回传。 */
    public record NewOrder(long correlationId, OrderRequest request) implements Message {
    }

    /** 撤单：同样携带 correlationId，撤单结果按原值回传。 */
    public record Cancel(long correlationId, long orderId, long userId, int symbolId)
            implements Message {
    }

    /**
     * 冻结回执。
     *
     * @param symbolId    交易对 ID（pairId），WAL 模块据此路由到 Order Slot
     * @param result      {@code AccountResult} 结果码
     * @param accountSlot 处理该请求的 Account Slot（便于排障/指标）
     */
    public record FreezeAck(
            long orderId, long freezeId, long userId, int symbolId, byte result, int accountSlot)
            implements Message {
    }

    private OrderIngressCodec() {
    }

    /** 消息所属交易对（pairId）：WAL 模块按此计算 Order Slot。 */
    public static int symbolId(Message message) {
        return switch (message) {
            case NewOrder newOrder -> newOrder.request().symbolId();
            case Cancel cancel -> cancel.symbolId();
            case FreezeAck ack -> ack.symbolId();
        };
    }

    /**
     * 只读取轻量路由头的类型字节并校验为三种已定义类型之一；不解析后续字段、不分配对象。
     * 用于 WAL/入口路由的快速路径。
     */
    public static byte type(byte[] payload) {
        requireRoutingHeader(payload);
        byte type = payload[ROUTING_TYPE_OFFSET];
        if (type != TYPE_NEW_ORDER && type != TYPE_CANCEL && type != TYPE_FREEZE_ACK) {
            throw new IllegalArgumentException("unknown order ingress type: " + type);
        }
        return type;
    }

    /**
     * 只读取轻量路由头中的 symbolId（偏移 {@value #ROUTING_SYMBOL_ID_OFFSET} 的大端 int）；
     * 不解析后续字段、不分配对象。调用方通常先用 {@link #type(byte[])} 校验消息类型。
     */
    public static int symbolId(byte[] payload) {
        requireRoutingHeader(payload);
        int offset = ROUTING_SYMBOL_ID_OFFSET;
        return ((payload[offset] & 0xFF) << 24)
                | ((payload[offset + 1] & 0xFF) << 16)
                | ((payload[offset + 2] & 0xFF) << 8)
                | (payload[offset + 3] & 0xFF);
    }

    private static void requireRoutingHeader(byte[] payload) {
        if (payload == null || payload.length < ROUTING_HEADER_LENGTH) {
            throw new IllegalArgumentException(
                    "order ingress message too short for routing header: "
                            + (payload == null ? 0 : payload.length));
        }
    }

    public static byte[] encodeNewOrder(long correlationId, OrderRequest request) {
        return encode(out -> {
            out.writeByte(TYPE_NEW_ORDER);
            out.writeLong(correlationId);
            out.writeLong(request.orderId());
            out.writeLong(request.userId());
            out.writeInt(request.symbolId());
            out.writeByte(request.side());
            out.writeByte(request.orderType());
            out.writeLong(request.price());
            out.writeLong(request.quantity());
            out.writeUTF(request.clientOrderId() == null ? "" : request.clientOrderId());
            out.writeLong(request.timestamp());
            // 仅市价买入（amount != 0）在末尾追加 8 字节预算，限价单线格式与旧版保持一致，
            // 避免改变既有批次字节数与 WAL 水位容量口径；旧消息无该字段时按 0 解码。
            if (request.amount() != 0L) {
                out.writeLong(request.amount());
            }
        });
    }

    public static byte[] encodeCancel(long correlationId, long orderId, long userId, int symbolId) {
        return encode(out -> {
            out.writeByte(TYPE_CANCEL);
            out.writeLong(correlationId);
            out.writeLong(orderId);
            out.writeLong(userId);
            out.writeInt(symbolId);
        });
    }

    public static byte[] encodeFreezeAck(
            long orderId, long freezeId, long userId, int symbolId, byte result, int accountSlot) {
        return encode(out -> {
            out.writeByte(TYPE_FREEZE_ACK);
            out.writeLong(orderId);
            out.writeLong(freezeId);
            out.writeLong(userId);
            out.writeInt(symbolId);
            out.writeByte(result);
            out.writeInt(accountSlot);
        });
    }

    public static Message decode(byte[] payload) {
        if (payload == null) {
            throw new IllegalArgumentException("order ingress message is null");
        }
        return decode(payload, 0, payload.length);
    }

    /**
     * 直接从字节切片解码入口消息，不创建 {@code ByteArrayInputStream}/{@code DataInputStream}，
     * 也不拷贝 payload。供 Order Slot 批次信封在 batch decode 时一次性解出消息对象集。
     */
    public static Message decode(byte[] payload, int offset, int length) {
        if (payload == null || offset < 0 || length < 0
                || offset > payload.length - length) {
            throw new IllegalArgumentException(
                    "invalid order ingress message slice: offset=" + offset
                            + ", length=" + length);
        }
        if (length < 1) {
            throw new IllegalArgumentException("order ingress message is empty");
        }
        byte type = payload[offset];
        return switch (type) {
            case TYPE_NEW_ORDER -> decodeNewOrder(payload, offset, length);
            case TYPE_CANCEL -> decodeCancel(payload, offset, length);
            case TYPE_FREEZE_ACK -> decodeFreezeAck(payload, offset, length);
            default -> throw new IllegalArgumentException("unknown order ingress type: " + type);
        };
    }

    /** NEW_ORDER 固定前缀：type + correlationId + orderId + userId + symbolId + side + orderType + price + quantity。 */
    private static final int NEW_ORDER_FIXED_PREFIX_LENGTH =
            1 + Long.BYTES + Long.BYTES + Long.BYTES + Integer.BYTES + 1 + 1
                    + Long.BYTES + Long.BYTES;
    /** NEW_ORDER 旧版最小长度（无末尾 amount）：固定前缀 + UTF 长度(2) + timestamp(8)。 */
    private static final int NEW_ORDER_MIN_LENGTH =
            NEW_ORDER_FIXED_PREFIX_LENGTH + Short.BYTES + Long.BYTES;
    /** CANCEL 固定长度：type + correlationId + orderId + userId + symbolId。 */
    private static final int CANCEL_LENGTH = 1 + Long.BYTES * 3 + Integer.BYTES;
    /** FREEZE_ACK 固定长度：type + orderId + freezeId + userId + symbolId + result + accountSlot。 */
    private static final int FREEZE_ACK_LENGTH =
            1 + Long.BYTES * 3 + Integer.BYTES + 1 + Integer.BYTES;

    private static Message decodeNewOrder(byte[] payload, int offset, int length) {
        if (length < NEW_ORDER_MIN_LENGTH) {
            throw new IllegalArgumentException(
                    "order ingress NEW_ORDER too short: length=" + length
                            + ", min=" + NEW_ORDER_MIN_LENGTH);
        }
        int end = offset + length;
        int p = offset + 1;
        long correlationId = readLong(payload, p);
        p += Long.BYTES;
        long orderId = readLong(payload, p);
        p += Long.BYTES;
        long userId = readLong(payload, p);
        p += Long.BYTES;
        int symbolId = readInt(payload, p);
        p += Integer.BYTES;
        byte side = payload[p++];
        byte orderType = payload[p++];
        long price = readLong(payload, p);
        p += Long.BYTES;
        long quantity = readLong(payload, p);
        p += Long.BYTES;
        int utfLength = readUnsignedShort(payload, p);
        p += Short.BYTES;
        if (utfLength > end - p - Long.BYTES) {
            throw new IllegalArgumentException(
                    "order ingress NEW_ORDER truncated clientOrderId: utfLength=" + utfLength);
        }
        String clientOrderId = decodeModifiedUtf8(payload, p, utfLength);
        p += utfLength;
        long timestamp = readLong(payload, p);
        p += Long.BYTES;
        int amountBytes = end - p;
        long amount;
        if (amountBytes == 0) {
            amount = 0L; // 兼容旧版消息：无 amount 字段。
        } else if (amountBytes == Long.BYTES) {
            amount = readLong(payload, p);
        } else {
            throw new IllegalArgumentException(
                    "order ingress NEW_ORDER trailing bytes: " + amountBytes);
        }
        return new NewOrder(
                correlationId,
                new OrderRequest(
                        orderId, userId, symbolId, side, orderType,
                        price, quantity, clientOrderId, timestamp, amount));
    }

    private static Message decodeCancel(byte[] payload, int offset, int length) {
        if (length < CANCEL_LENGTH) {
            throw new IllegalArgumentException(
                    "order ingress CANCEL too short: length=" + length
                            + ", min=" + CANCEL_LENGTH);
        }
        int p = offset + 1;
        long correlationId = readLong(payload, p);
        p += Long.BYTES;
        long orderId = readLong(payload, p);
        p += Long.BYTES;
        long userId = readLong(payload, p);
        p += Long.BYTES;
        int symbolId = readInt(payload, p);
        return new Cancel(correlationId, orderId, userId, symbolId);
    }

    private static Message decodeFreezeAck(byte[] payload, int offset, int length) {
        if (length < FREEZE_ACK_LENGTH) {
            throw new IllegalArgumentException(
                    "order ingress FREEZE_ACK too short: length=" + length
                            + ", min=" + FREEZE_ACK_LENGTH);
        }
        int p = offset + 1;
        long orderId = readLong(payload, p);
        p += Long.BYTES;
        long freezeId = readLong(payload, p);
        p += Long.BYTES;
        long userId = readLong(payload, p);
        p += Long.BYTES;
        int symbolId = readInt(payload, p);
        p += Integer.BYTES;
        byte result = payload[p++];
        int accountSlot = readInt(payload, p);
        return new FreezeAck(orderId, freezeId, userId, symbolId, result, accountSlot);
    }

    private static long readLong(byte[] payload, int offset) {
        return ((long) (payload[offset] & 0xFF) << 56)
                | ((long) (payload[offset + 1] & 0xFF) << 48)
                | ((long) (payload[offset + 2] & 0xFF) << 40)
                | ((long) (payload[offset + 3] & 0xFF) << 32)
                | ((long) (payload[offset + 4] & 0xFF) << 24)
                | ((long) (payload[offset + 5] & 0xFF) << 16)
                | ((long) (payload[offset + 6] & 0xFF) << 8)
                | (payload[offset + 7] & 0xFF);
    }

    private static int readInt(byte[] payload, int offset) {
        return ((payload[offset] & 0xFF) << 24)
                | ((payload[offset + 1] & 0xFF) << 16)
                | ((payload[offset + 2] & 0xFF) << 8)
                | (payload[offset + 3] & 0xFF);
    }

    private static int readUnsignedShort(byte[] payload, int offset) {
        return ((payload[offset] & 0xFF) << 8) | (payload[offset + 1] & 0xFF);
    }

    /** 解析 {@code DataOutputStream.writeUTF} 的 modified UTF-8 格式。 */
    private static String decodeModifiedUtf8(byte[] payload, int offset, int length) {
        boolean ascii = true;
        for (int i = 0; i < length; i++) {
            if ((payload[offset + i] & 0x80) != 0) {
                ascii = false;
                break;
            }
        }
        if (ascii) {
            return new String(payload, offset, length, StandardCharsets.ISO_8859_1);
        }
        char[] chars = new char[length];
        int p = offset;
        int end = offset + length;
        int count = 0;
        while (p < end) {
            int b1 = payload[p++] & 0xFF;
            switch (b1 >> 4) {
                case 0, 1, 2, 3, 4, 5, 6, 7 -> chars[count++] = (char) b1;
                case 12, 13 -> {
                    if (p >= end) {
                        throw malformedUtf8();
                    }
                    int b2 = payload[p++] & 0xFF;
                    if ((b2 & 0xC0) != 0x80) {
                        throw malformedUtf8();
                    }
                    chars[count++] = (char) (((b1 & 0x1F) << 6) | (b2 & 0x3F));
                }
                case 14 -> {
                    if (end - p < 2) {
                        throw malformedUtf8();
                    }
                    int b2 = payload[p++] & 0xFF;
                    int b3 = payload[p++] & 0xFF;
                    if ((b2 & 0xC0) != 0x80 || (b3 & 0xC0) != 0x80) {
                        throw malformedUtf8();
                    }
                    chars[count++] = (char) (((b1 & 0x0F) << 12)
                            | ((b2 & 0x3F) << 6) | (b3 & 0x3F));
                }
                default -> throw malformedUtf8();
            }
        }
        return new String(chars, 0, count);
    }

    private static IllegalArgumentException malformedUtf8() {
        return new IllegalArgumentException("malformed order ingress clientOrderId UTF");
    }

    private interface Writer {
        void write(DataOutputStream out) throws IOException;
    }

    private static byte[] encode(Writer writer) {
        try {
            ByteArrayOutputStream bytes = new ByteArrayOutputStream(128);
            try (DataOutputStream out = new DataOutputStream(bytes)) {
                writer.write(out);
            }
            return bytes.toByteArray();
        } catch (IOException e) {
            throw new UncheckedIOException("failed to encode order ingress message", e);
        }
    }
}
