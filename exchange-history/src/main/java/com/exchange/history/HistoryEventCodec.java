package com.exchange.history;

import com.exchange.common.history.HistoryEvent;
import java.nio.ByteBuffer;

/**
 * 历史事件在 Kafka value 中的过渡二进制编码。
 *
 * <p>固定长度、逐字段编码，避免字符串与 JSON 分配；后续消费端可用
 * {@link #decode(byte[])} 直接还原成 {@link HistoryEvent}。格式带版本号，
 * 后续字段调整必须升级 {@link #VERSION}。</p>
 */
public final class HistoryEventCodec {

    public static final byte VERSION = 1;
    public static final int ENCODED_LENGTH =
            2 + 15 * Long.BYTES + 2 * Integer.BYTES + 5;

    private HistoryEventCodec() {
    }

    public static byte[] encode(HistoryEvent event) {
        ByteBuffer buffer = ByteBuffer.allocate(ENCODED_LENGTH);
        buffer.put(VERSION);
        buffer.put(event.kind);
        buffer.putLong(event.eventId);
        buffer.putLong(event.tsMicros);
        buffer.putLong(event.updatedAtMicros);
        buffer.putLong(event.orderId);
        buffer.putLong(event.userId);
        buffer.putLong(event.tradeId);
        buffer.putLong(event.takerOrderId);
        buffer.putLong(event.makerOrderId);
        buffer.putLong(event.price);
        buffer.putLong(event.quantity);
        buffer.putLong(event.amount);
        buffer.putLong(event.filledQuantity);
        buffer.putLong(event.remainingQuantity);
        buffer.putLong(event.availableAfter);
        buffer.putLong(event.frozenAfter);
        buffer.putInt(event.symbolId);
        buffer.putInt(event.accountId);
        buffer.put(event.side);
        buffer.put(event.status);
        buffer.put(event.reason);
        buffer.put(event.op);
        buffer.put(event.takerSide);
        return buffer.array();
    }

    public static HistoryEvent decode(byte[] payload) {
        if (payload == null || payload.length != ENCODED_LENGTH) {
            throw new IllegalArgumentException(
                    "invalid history event length: "
                            + (payload == null ? -1 : payload.length));
        }
        ByteBuffer buffer = ByteBuffer.wrap(payload);
        byte version = buffer.get();
        if (version != VERSION) {
            throw new IllegalArgumentException("unsupported history event version: " + version);
        }
        HistoryEvent event = new HistoryEvent();
        event.kind = buffer.get();
        event.eventId = buffer.getLong();
        event.tsMicros = buffer.getLong();
        event.updatedAtMicros = buffer.getLong();
        event.orderId = buffer.getLong();
        event.userId = buffer.getLong();
        event.tradeId = buffer.getLong();
        event.takerOrderId = buffer.getLong();
        event.makerOrderId = buffer.getLong();
        event.price = buffer.getLong();
        event.quantity = buffer.getLong();
        event.amount = buffer.getLong();
        event.filledQuantity = buffer.getLong();
        event.remainingQuantity = buffer.getLong();
        event.availableAfter = buffer.getLong();
        event.frozenAfter = buffer.getLong();
        event.symbolId = buffer.getInt();
        event.accountId = buffer.getInt();
        event.side = buffer.get();
        event.status = buffer.get();
        event.reason = buffer.get();
        event.op = buffer.get();
        event.takerSide = buffer.get();
        return event;
    }
}
