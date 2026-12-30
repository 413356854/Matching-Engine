package com.exchange.common.rpc;

import com.exchange.common.notify.OrderNotificationRecord;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;

/**
 * 委托通知队列（{@code order-notify-aeron}，默认 Stream 1950）的批量信封编解码。
 *
 * <pre>
 * batch := magic:int("ONBT") | version:short(4) | slot:int | count:int
 *          | count × record
 * record := orderId:long | userId:long | symbolId:int | status:byte | rejectReason:byte
 *           | quantity:long | filledQuantity:long | filledAmount:long
 *           | submittedAtMicros:long | submittedAtNanos:long | updatedAtMicros:long
 *           | clientOrderIdLen:uint16 | clientOrderId:utf8[clientOrderIdLen]
 * </pre>
 *
 * <p>v2 在记录中增加高精度下单时间戳（{@code submittedAtMicros} / {@code submittedAtNanos}），
 * 与 {@code updatedAtMicros} 一起用于计算“下单 → 状态更新 → 用户收到通知”的延迟；
 * {@code submittedAtNanos} 为 Gateway 入口捕获的 {@code System.nanoTime()}，同主机跨进程可用
 * 其差值精确算延迟（不依赖各进程各自的墙钟锚点）。v3 删除 {@code avgPrice} 字段（成交均价由
 * 客户端按 {@code filledAmount / filledQuantity} 与交易对精度自行处理），记录长度 78→70 字节。
 * v4 在固定 70 字节字段之后追加变长 {@code clientOrderId}（uint16 长度 + UTF-8 字节），
 * 与系统分配的 {@code orderId} 一起下发供用户对标下单；单条 clientOrderId 超过
 * {@value #MAX_CLIENT_ORDER_ID_BYTES} 字节时在 UTF-8 字符边界截断。</p>
 *
 * <p>记录由 Order Slot 线程按入站批次收集，同一委托在一个批次内只保留最后一次状态（例如
 * freezeAck 的下单成功通知会被撮合后的成交状态覆盖），单批最多 {@value #MAX_RECORDS} 条。
 * 发布端非阻塞 best-effort 发送，不进入 WAL / history。</p>
 */
public final class OrderNotificationBatchCodec {

    /** "ONBT"：Order Notification Batch Transport。 */
    public static final int MAGIC = 0x4F4E4254;
    public static final short VERSION = 4;
    public static final int HEADER_LENGTH =
            Integer.BYTES + Short.BYTES + Integer.BYTES + Integer.BYTES;
    /** 记录固定前缀长度（不含末尾变长 clientOrderId 的长度前缀与内容）。 */
    public static final int FIXED_RECORD_LENGTH =
            2 * Long.BYTES + Integer.BYTES + 2 + 6 * Long.BYTES;
    /** 单条委托通知允许携带的最大 clientOrderId UTF-8 字节数（超出在字符边界截断）。 */
    public static final int MAX_CLIENT_ORDER_ID_BYTES = 256;
    /** clientOrderId 为空时的记录长度：固定前缀 + uint16 长度前缀（0）。 */
    public static final int MIN_RECORD_LENGTH =
            FIXED_RECORD_LENGTH + Short.BYTES;
    /** clientOrderId 达到上限时的记录长度。 */
    public static final int MAX_RECORD_LENGTH =
            MIN_RECORD_LENGTH + MAX_CLIENT_ORDER_ID_BYTES;
    public static final int MAX_RECORDS = BatchLimits.BATCH_MAX_RECORDS;
    /** 单帧最大信封字节数（{@code HEADER_LENGTH + MAX_RECORDS × MAX_RECORD_LENGTH}）。 */
    public static final int MAX_ENVELOPE_LENGTH =
            HEADER_LENGTH + MAX_RECORDS * MAX_RECORD_LENGTH;

    private OrderNotificationBatchCodec() {
    }

    public record Batch(int slot, List<OrderNotificationRecord> records) {
        public Batch {
            if (slot < 0) {
                throw new IllegalArgumentException("slot must be >= 0");
            }
            if (records == null) {
                throw new IllegalArgumentException("records must not be null");
            }
            if (records.isEmpty()) {
                throw new IllegalArgumentException("order notification batch must not be empty");
            }
            if (records.size() > MAX_RECORDS) {
                throw new IllegalArgumentException(
                        "order notification batch exceeds " + MAX_RECORDS
                                + ": " + records.size());
            }
        }
    }

    /** 校验信封头与负载长度；供 {@link #decode} 与直接读取 DirectBuffer 的消费端共用。 */
    public static void validateHeader(
            int magic, int version, int slot, int count, int payloadLength) {
        if (magic != MAGIC) {
            throw new IllegalArgumentException(
                    "invalid order notification batch magic: 0x"
                            + Integer.toHexString(magic));
        }
        if (version != VERSION) {
            throw new IllegalArgumentException(
                    "unsupported order notification batch version: " + version);
        }
        if (slot < 0) {
            throw new IllegalArgumentException(
                    "invalid order notification batch slot: " + slot);
        }
        if (count < 1 || count > MAX_RECORDS) {
            throw new IllegalArgumentException(
                    "invalid order notification batch record count: " + count);
        }
        long minLength = HEADER_LENGTH + (long) count * MIN_RECORD_LENGTH;
        long maxLength = HEADER_LENGTH + (long) count * MAX_RECORD_LENGTH;
        if (payloadLength < minLength || payloadLength > maxLength) {
            throw new IllegalArgumentException(
                    "invalid order notification batch length: " + payloadLength
                            + " for count=" + count);
        }
    }

    /** 单批记录数（clientOrderId 均为空时）对应的信封字节数。 */
    public static int envelopeLength(int recordCount) {
        return HEADER_LENGTH + recordCount * MIN_RECORD_LENGTH;
    }

    public static byte[] encode(int slot, List<OrderNotificationRecord> records) {
        Batch batch = new Batch(slot, records);
        int length = encodedLength(batch.records());
        byte[] bytes = new byte[length];
        int p = putHeader(bytes, batch.slot(), batch.records().size());
        for (OrderNotificationRecord record : batch.records()) {
            if (record == null) {
                throw new IllegalArgumentException("order notification record must not be null");
            }
            p = putRecord(bytes, p, record);
        }
        return bytes;
    }

    /**
     * 直接编码到调用方复用缓冲区（从 {@code records[from, to)} 取记录），不产生中间数组；
     * 返回写入字节数。{@code target} 至少需本次编码实际长度（最长
     * {@link #MAX_ENVELOPE_LENGTH} 字节）容量。
     */
    public static int encode(
            int slot,
            OrderNotificationRecord[] records,
            int from,
            int to,
            byte[] target) {
        if (slot < 0) {
            throw new IllegalArgumentException("slot must be >= 0");
        }
        if (records == null) {
            throw new IllegalArgumentException("records must not be null");
        }
        int count = to - from;
        if (count < 1 || count > MAX_RECORDS || from < 0 || to > records.length) {
            throw new IllegalArgumentException(
                    "invalid order notification batch range: from=" + from
                            + " to=" + to + " length=" + records.length);
        }
        int length = HEADER_LENGTH;
        for (int i = from; i < to; i++) {
            OrderNotificationRecord record = records[i];
            if (record == null) {
                throw new IllegalArgumentException("order notification record must not be null");
            }
            length += recordLength(record);
        }
        if (target == null || target.length < length) {
            throw new IllegalArgumentException(
                    "order notification encode buffer too small: need=" + length
                            + " available=" + (target == null ? 0 : target.length));
        }
        int p = putHeader(target, slot, count);
        for (int i = from; i < to; i++) {
            p = putRecord(target, p, records[i]);
        }
        return length;
    }

    private static int encodedLength(List<OrderNotificationRecord> records) {
        int length = HEADER_LENGTH;
        for (OrderNotificationRecord record : records) {
            if (record == null) {
                throw new IllegalArgumentException("order notification record must not be null");
            }
            length += recordLength(record);
        }
        return length;
    }

    private static int recordLength(OrderNotificationRecord record) {
        return FIXED_RECORD_LENGTH + Short.BYTES
                + utf8TruncatedLength(record.clientOrderId(), MAX_CLIENT_ORDER_ID_BYTES);
    }

    private static int putHeader(byte[] target, int slot, int count) {
        int p = 0;
        BigEndianBytes.putInt(target, p, MAGIC);
        p += Integer.BYTES;
        BigEndianBytes.putShort(target, p, VERSION);
        p += Short.BYTES;
        BigEndianBytes.putInt(target, p, slot);
        p += Integer.BYTES;
        BigEndianBytes.putInt(target, p, count);
        p += Integer.BYTES;
        return p;
    }

    private static int putRecord(byte[] target, int p, OrderNotificationRecord record) {
        BigEndianBytes.putLong(target, p, record.orderId());
        p += Long.BYTES;
        BigEndianBytes.putLong(target, p, record.userId());
        p += Long.BYTES;
        BigEndianBytes.putInt(target, p, record.symbolId());
        p += Integer.BYTES;
        target[p++] = record.status();
        target[p++] = record.rejectReason();
        BigEndianBytes.putLong(target, p, record.quantity());
        p += Long.BYTES;
        BigEndianBytes.putLong(target, p, record.filledQuantity());
        p += Long.BYTES;
        BigEndianBytes.putLong(target, p, record.filledAmount());
        p += Long.BYTES;
        BigEndianBytes.putLong(target, p, record.submittedAtMicros());
        p += Long.BYTES;
        BigEndianBytes.putLong(target, p, record.submittedAtNanos());
        p += Long.BYTES;
        BigEndianBytes.putLong(target, p, record.updatedAtMicros());
        p += Long.BYTES;
        String clientOrderId = record.clientOrderId();
        int utfLength = utf8TruncatedLength(clientOrderId, MAX_CLIENT_ORDER_ID_BYTES);
        BigEndianBytes.putShort(target, p, (short) utfLength);
        p += Short.BYTES;
        return putUtf8Truncated(target, p, clientOrderId, MAX_CLIENT_ORDER_ID_BYTES);
    }

    public static Batch decode(byte[] payload) {
        if (payload == null || payload.length < HEADER_LENGTH) {
            throw new IllegalArgumentException(
                    "order notification batch too short: "
                            + (payload == null ? 0 : payload.length));
        }
        int p = 0;
        int magic = BigEndianBytes.getInt(payload, p);
        p += Integer.BYTES;
        short version = BigEndianBytes.getShort(payload, p);
        p += Short.BYTES;
        int slot = BigEndianBytes.getInt(payload, p);
        p += Integer.BYTES;
        int count = BigEndianBytes.getInt(payload, p);
        p += Integer.BYTES;
        validateHeader(magic, version, slot, count, payload.length);
        List<OrderNotificationRecord> records = new ArrayList<>(count);
        for (int i = 0; i < count; i++) {
            if (payload.length - p < MIN_RECORD_LENGTH) {
                throw new IllegalArgumentException(
                        "order notification record truncated at index " + i);
            }
            long orderId = BigEndianBytes.getLong(payload, p);
            p += Long.BYTES;
            long userId = BigEndianBytes.getLong(payload, p);
            p += Long.BYTES;
            int symbolId = BigEndianBytes.getInt(payload, p);
            p += Integer.BYTES;
            byte status = payload[p++];
            byte rejectReason = payload[p++];
            long quantity = BigEndianBytes.getLong(payload, p);
            p += Long.BYTES;
            long filledQuantity = BigEndianBytes.getLong(payload, p);
            p += Long.BYTES;
            long filledAmount = BigEndianBytes.getLong(payload, p);
            p += Long.BYTES;
            long submittedAtMicros = BigEndianBytes.getLong(payload, p);
            p += Long.BYTES;
            long submittedAtNanos = BigEndianBytes.getLong(payload, p);
            p += Long.BYTES;
            long updatedAtMicros = BigEndianBytes.getLong(payload, p);
            p += Long.BYTES;
            int clientOrderIdLength = BigEndianBytes.getShort(payload, p) & 0xFFFF;
            p += Short.BYTES;
            if (clientOrderIdLength > MAX_CLIENT_ORDER_ID_BYTES
                    || clientOrderIdLength > payload.length - p) {
                throw new IllegalArgumentException(
                        "invalid order notification clientOrderId length: "
                                + clientOrderIdLength);
            }
            String clientOrderId = clientOrderIdLength == 0
                    ? ""
                    : new String(payload, p, clientOrderIdLength, StandardCharsets.UTF_8);
            p += clientOrderIdLength;
            records.add(new OrderNotificationRecord(
                    orderId, userId, symbolId, status, rejectReason,
                    quantity, filledQuantity, filledAmount,
                    submittedAtMicros, submittedAtNanos, updatedAtMicros, clientOrderId));
        }
        if (p != payload.length) {
            throw new IllegalArgumentException(
                    "order notification batch has trailing bytes: "
                            + (payload.length - p));
        }
        return new Batch(slot, records);
    }

    /** 是否为委托通知批次信封；仅检查固定魔数。 */
    public static boolean isBatch(byte[] payload) {
        return payload != null
                && payload.length >= Integer.BYTES
                && ((payload[0] & 0xFF) << 24
                        | (payload[1] & 0xFF) << 16
                        | (payload[2] & 0xFF) << 8
                        | (payload[3] & 0xFF)) == MAGIC;
    }

    private static int utf8TruncatedLength(String value, int maxBytes) {
        if (value == null || value.isEmpty()) {
            return 0;
        }
        int bytes = 0;
        for (int i = 0; i < value.length();) {
            int codePoint = value.codePointAt(i);
            int chars = Character.charCount(codePoint);
            int size = utf8Size(codePoint);
            if (bytes + size > maxBytes) {
                break;
            }
            bytes += size;
            i += chars;
        }
        return bytes;
    }

    private static int utf8Size(int codePoint) {
        if (codePoint >= Character.MIN_SURROGATE && codePoint <= Character.MAX_SURROGATE) {
            return 1; // 未配对代理项按 '?' 编码，保持输出为合法 UTF-8
        }
        if (codePoint <= 0x7F) {
            return 1;
        }
        if (codePoint <= 0x7FF) {
            return 2;
        }
        if (codePoint <= 0xFFFF) {
            return 3;
        }
        return 4;
    }

    private static int putUtf8Truncated(byte[] target, int p, String value, int maxBytes) {
        if (value == null || value.isEmpty()) {
            return p;
        }
        int written = 0;
        for (int i = 0; i < value.length();) {
            int codePoint = value.codePointAt(i);
            int chars = Character.charCount(codePoint);
            int size = utf8Size(codePoint);
            if (written + size > maxBytes) {
                break;
            }
            if (codePoint >= Character.MIN_SURROGATE && codePoint <= Character.MAX_SURROGATE) {
                codePoint = '?';
            }
            if (codePoint <= 0x7F) {
                target[p++] = (byte) codePoint;
            } else if (codePoint <= 0x7FF) {
                target[p++] = (byte) (0xC0 | (codePoint >> 6));
                target[p++] = (byte) (0x80 | (codePoint & 0x3F));
            } else if (codePoint <= 0xFFFF) {
                target[p++] = (byte) (0xE0 | (codePoint >> 12));
                target[p++] = (byte) (0x80 | ((codePoint >> 6) & 0x3F));
                target[p++] = (byte) (0x80 | (codePoint & 0x3F));
            } else {
                target[p++] = (byte) (0xF0 | (codePoint >> 18));
                target[p++] = (byte) (0x80 | ((codePoint >> 12) & 0x3F));
                target[p++] = (byte) (0x80 | ((codePoint >> 6) & 0x3F));
                target[p++] = (byte) (0x80 | (codePoint & 0x3F));
            }
            written += size;
            i += chars;
        }
        return p;
    }
}
