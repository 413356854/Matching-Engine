package com.exchange.common.rpc;

import com.exchange.common.api.OrderRequest;
import java.io.UncheckedIOException;
import java.io.UTFDataFormatException;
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
 * {@link #type(byte[])} / {@link #symbolId(byte[])} 读取，无需解析后续字段或构造消息对象。
 * NEW_ORDER 的 orderId 固定在偏移 {@value #NEW_ORDER_ORDER_ID_OFFSET}（大端 long），
 * Gateway 以 0 占位，WAL 在写盘/分发前用 {@link #writeNewOrderOrderId(byte[], long)} 原地赋号，
 * 启动恢复用 {@link #newOrderOrderId(byte[])} 扫描已提交前缀取最大订单号。
 * Order Slot 批次入口由 {@link OrderSlotBatchCodec#decodeMessagesForSlot(byte[], int, int)}
 * （或 {@link OrderSlotBatchCodec#decodeMessages(byte[])}）按批次一次性调用
 * {@link #decodeForOrderSlot(byte[], int, int)} / {@link #decode(byte[], int, int)} 解码全部入口消息对象。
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
     * NEW_ORDER 中 orderId 的固定偏移：类型(1) + correlationId(8) = 9；8 字节大端 long。
     * Gateway 写 0 占位，WAL 消费线程落盘前原地写入系统自增 orderId。
     */
    public static final int NEW_ORDER_ORDER_ID_OFFSET = 1 + Long.BYTES;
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

    /**
     * 读取 NEW_ORDER 固定偏移处的 orderId（大端 long）；不解析其余字段、不分配对象。
     * 供 WAL 启动恢复扫描已提交 WAL 前缀计算最大已用订单号。
     */
    public static long newOrderOrderId(byte[] payload) {
        requireNewOrderOrderIdField(payload);
        return readLong(payload, NEW_ORDER_ORDER_ID_OFFSET);
    }

    /**
     * WAL 赋号：原地写入 NEW_ORDER 固定偏移处的 orderId（大端 long）。仅 WAL 单线程消费入口调用，
     * 写入后该 payload 才进入 WAL 批次与下游 Order Slot 批次。
     */
    public static void writeNewOrderOrderId(byte[] payload, long orderId) {
        requireNewOrderOrderIdField(payload);
        if (orderId <= 0L) {
            throw new IllegalArgumentException("orderId must be > 0: " + orderId);
        }
        putLong(payload, NEW_ORDER_ORDER_ID_OFFSET, orderId);
    }

    private static void requireNewOrderOrderIdField(byte[] payload) {
        if (payload == null
                || payload.length < NEW_ORDER_ORDER_ID_OFFSET + Long.BYTES) {
            throw new IllegalArgumentException(
                    "order ingress NEW_ORDER too short for orderId: "
                            + (payload == null ? 0 : payload.length));
        }
        if (payload[ROUTING_TYPE_OFFSET] != TYPE_NEW_ORDER) {
            throw new IllegalArgumentException(
                    "order ingress message is not NEW_ORDER: type="
                            + payload[ROUTING_TYPE_OFFSET]);
        }
    }

    public static byte[] encodeNewOrder(long correlationId, OrderRequest request) {
        int length = newOrderLength(request);
        byte[] bytes = new byte[length];
        writeNewOrder(bytes, correlationId, request);
        return bytes;
    }

    /** NEW_ORDER 编码所需精确字节数（含 clientOrderId 的 modified-UTF8 字节）。 */
    public static int newOrderLength(OrderRequest request) {
        if (request == null) {
            throw new IllegalArgumentException("request must not be null");
        }
        String clientOrderId = request.clientOrderId() == null ? "" : request.clientOrderId();
        int utfLength = modifiedUtf8Length(clientOrderId);
        if (utfLength > 65535) {
            throw new UncheckedIOException(
                    new UTFDataFormatException("encoded string too long: " + utfLength + " bytes"));
        }
        return NEW_ORDER_FIXED_PREFIX_LENGTH
                + Short.BYTES + utfLength + Long.BYTES
                // 仅市价买入（amount != 0）在末尾追加 8 字节预算，限价单线格式与旧版保持一致，
                // 避免改变既有批次字节数与 WAL 水位容量口径；旧消息无该字段时按 0 解码。
                + (request.amount() != 0L ? Long.BYTES : 0);
    }

    /** 把 NEW_ORDER 编码进调用方复用缓冲，返回写入长度；不再分配 BOAS/DataOutputStream/结果数组。 */
    public static int encodeNewOrderInto(
            long correlationId, OrderRequest request, byte[] target) {
        int length = newOrderLength(request);
        requireTarget(target, length);
        writeNewOrder(target, correlationId, request);
        return length;
    }

    public static byte[] encodeCancel(long correlationId, long orderId, long userId, int symbolId) {
        byte[] bytes = new byte[CANCEL_LENGTH];
        writeCancel(bytes, correlationId, orderId, userId, symbolId);
        return bytes;
    }

    /** 把 CANCEL 编码进调用方复用缓冲，返回写入长度（固定 {@link #CANCEL_LENGTH}）。 */
    public static int encodeCancelInto(
            long correlationId, long orderId, long userId, int symbolId, byte[] target) {
        requireTarget(target, CANCEL_LENGTH);
        writeCancel(target, correlationId, orderId, userId, symbolId);
        return CANCEL_LENGTH;
    }

    public static byte[] encodeFreezeAck(
            long orderId, long freezeId, long userId, int symbolId, byte result, int accountSlot) {
        byte[] bytes = new byte[FREEZE_ACK_LENGTH];
        writeFreezeAck(bytes, orderId, freezeId, userId, symbolId, result, accountSlot);
        return bytes;
    }

    /** 把 FREEZE_ACK 编码进调用方复用缓冲，返回写入长度（固定 {@link #FREEZE_ACK_LENGTH}）。 */
    public static int encodeFreezeAckInto(
            long orderId, long freezeId, long userId, int symbolId, byte result,
            int accountSlot, byte[] target) {
        requireTarget(target, FREEZE_ACK_LENGTH);
        writeFreezeAck(target, orderId, freezeId, userId, symbolId, result, accountSlot);
        return FREEZE_ACK_LENGTH;
    }

    private static void requireTarget(byte[] target, int required) {
        if (target == null || target.length < required) {
            throw new IllegalArgumentException(
                    "order ingress encode target too small: required=" + required
                            + (target == null ? "" : ", capacity=" + target.length));
        }
    }

    private static void writeNewOrder(byte[] target, long correlationId, OrderRequest request) {
        int p = 0;
        target[p++] = TYPE_NEW_ORDER;
        p = putLong(target, p, correlationId);
        p = putLong(target, p, request.orderId());
        p = putLong(target, p, request.userId());
        p = putInt(target, p, request.symbolId());
        target[p++] = request.side();
        target[p++] = request.orderType();
        p = putLong(target, p, request.price());
        p = putLong(target, p, request.quantity());
        p = putUtf(target, p, request.clientOrderId() == null ? "" : request.clientOrderId());
        p = putLong(target, p, request.timestamp());
        if (request.amount() != 0L) {
            putLong(target, p, request.amount());
        }
    }

    private static void writeCancel(
            byte[] target, long correlationId, long orderId, long userId, int symbolId) {
        int p = 0;
        target[p++] = TYPE_CANCEL;
        p = putLong(target, p, correlationId);
        p = putLong(target, p, orderId);
        p = putLong(target, p, userId);
        putInt(target, p, symbolId);
    }

    private static void writeFreezeAck(
            byte[] target, long orderId, long freezeId, long userId, int symbolId,
            byte result, int accountSlot) {
        int p = 0;
        target[p++] = TYPE_FREEZE_ACK;
        p = putLong(target, p, orderId);
        p = putLong(target, p, freezeId);
        p = putLong(target, p, userId);
        p = putInt(target, p, symbolId);
        target[p++] = result;
        putInt(target, p, accountSlot);
    }

    private static int putLong(byte[] target, int p, long value) {
        target[p++] = (byte) (value >>> 56);
        target[p++] = (byte) (value >>> 48);
        target[p++] = (byte) (value >>> 40);
        target[p++] = (byte) (value >>> 32);
        target[p++] = (byte) (value >>> 24);
        target[p++] = (byte) (value >>> 16);
        target[p++] = (byte) (value >>> 8);
        target[p++] = (byte) value;
        return p;
    }

    private static int putInt(byte[] target, int p, int value) {
        target[p++] = (byte) (value >>> 24);
        target[p++] = (byte) (value >>> 16);
        target[p++] = (byte) (value >>> 8);
        target[p++] = (byte) value;
        return p;
    }

    /** 二进制布局与 {@code DataOutputStream.writeUTF} 一致：2 字节长度 + modified UTF-8。 */
    private static int putUtf(byte[] target, int p, String value) {
        int utfLength = modifiedUtf8Length(value);
        if (utfLength > 65535) {
            throw new UncheckedIOException(
                    new UTFDataFormatException("encoded string too long: " + utfLength + " bytes"));
        }
        target[p++] = (byte) (utfLength >>> 8);
        target[p++] = (byte) utfLength;
        for (int i = 0; i < value.length(); i++) {
            char c = value.charAt(i);
            if (c >= 0x0001 && c <= 0x007F) {
                target[p++] = (byte) c;
            } else if (c > 0x07FF) {
                target[p++] = (byte) (0xE0 | ((c >> 12) & 0x0F));
                target[p++] = (byte) (0x80 | ((c >> 6) & 0x3F));
                target[p++] = (byte) (0x80 | (c & 0x3F));
            } else {
                target[p++] = (byte) (0xC0 | ((c >> 6) & 0x1F));
                target[p++] = (byte) (0x80 | (c & 0x3F));
            }
        }
        return p;
    }

    private static int modifiedUtf8Length(String value) {
        int utfLength = 0;
        for (int i = 0; i < value.length(); i++) {
            char c = value.charAt(i);
            if (c >= 0x0001 && c <= 0x007F) {
                utfLength += 1;
            } else if (c > 0x07FF) {
                utfLength += 3;
            } else {
                utfLength += 2;
            }
        }
        return utfLength;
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
        return decodeMessage(payload, offset, length);
    }

    /**
     * Order Slot 入站批次热路径入口：与 {@link #decode(byte[], int, int)} 使用同一线格式和
     * 字段校验，并物化 {@code clientOrderId}（委托通知需要把它回传给用户做下单对标）。
     * 保留独立方法名便于后续按需做 clientOrderId 的零拷贝解码优化。
     */
    public static Message decodeForOrderSlot(byte[] payload, int offset, int length) {
        return decodeMessage(payload, offset, length);
    }

    private static Message decodeMessage(byte[] payload, int offset, int length) {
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
    public static final int CANCEL_LENGTH = 1 + Long.BYTES * 3 + Integer.BYTES;
    /** FREEZE_ACK 固定长度：type + orderId + freezeId + userId + symbolId + result + accountSlot。 */
    public static final int FREEZE_ACK_LENGTH =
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
}
