package com.exchange.common.rpc;

import com.exchange.common.kline.KlineInterval;
import com.exchange.common.kline.KlineSnapshot;
import java.nio.BufferUnderflowException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;

/**
 * 最新 K 线推送队列（{@code kline-aeron}，默认 Stream 1900）的定长消息编解码。
 *
 * <pre>
 * message := magic:int("KLSN") | version:short(1) | symbolId:int | intervalOrdinal:short
 *            | bucketStartMicros:long
 *            | openPrice:long | highPrice:long | lowPrice:long | closePrice:long
 *            | volume:long | amount:long | tradeCount:long
 * </pre>
 *
 * <p>消息由 marketdata 模块在每次行情聚合完成、内存 K 线快照发生变化后发出（非阻塞 offer，
 * websocket 未启动或背压时直接丢弃，下一秒的下一笔行情会携带最新快照）；websocket 模块
 * 消费后覆盖每个 {@code (symbolId, interval)} 的最新快照并随盘口帧推送。定长
 * {@value #MESSAGE_LENGTH} 字节。</p>
 */
public final class KlineSnapshotCodec {

    /** "KLSN"：Kline Snapshot。 */
    public static final int MAGIC = 0x4B4C534E;
    public static final short VERSION = 1;
    /** magic(4) + version(2) + symbolId(4) + intervalOrdinal(2) + 8 × long(64)。 */
    public static final int MESSAGE_LENGTH =
            Integer.BYTES + Short.BYTES + Integer.BYTES + Short.BYTES + 8 * Long.BYTES;

    private KlineSnapshotCodec() {
    }

    public static byte[] encode(KlineSnapshot snapshot) {
        validate(snapshot);
        byte[] bytes = new byte[MESSAGE_LENGTH];
        ByteBuffer out = ByteBuffer.wrap(bytes).order(ByteOrder.BIG_ENDIAN);
        out.putInt(MAGIC);
        out.putShort(VERSION);
        out.putInt(snapshot.symbolId());
        out.putShort((short) snapshot.interval().ordinal());
        out.putLong(snapshot.bucketStartMicros());
        out.putLong(snapshot.openPrice());
        out.putLong(snapshot.highPrice());
        out.putLong(snapshot.lowPrice());
        out.putLong(snapshot.closePrice());
        out.putLong(snapshot.volume());
        out.putLong(snapshot.amount());
        out.putLong(snapshot.tradeCount());
        return bytes;
    }

    public static KlineSnapshot decode(byte[] payload) {
        if (payload == null || payload.length < MESSAGE_LENGTH) {
            throw new IllegalArgumentException(
                    "kline snapshot too short: " + (payload == null ? 0 : payload.length));
        }
        if (payload.length != MESSAGE_LENGTH) {
            throw new IllegalArgumentException(
                    "invalid kline snapshot length: " + payload.length);
        }
        try {
            ByteBuffer in = ByteBuffer.wrap(payload).order(ByteOrder.BIG_ENDIAN);
            int magic = in.getInt();
            short version = in.getShort();
            if (magic != MAGIC) {
                throw new IllegalArgumentException(
                        "invalid kline snapshot magic: 0x" + Integer.toHexString(magic));
            }
            if (version != VERSION) {
                throw new IllegalArgumentException(
                        "unsupported kline snapshot version: " + version);
            }
            int symbolId = in.getInt();
            int ordinal = in.getShort() & 0xFFFF;
            KlineInterval[] intervals = KlineInterval.values();
            if (ordinal >= intervals.length) {
                throw new IllegalArgumentException(
                        "invalid kline interval ordinal: " + ordinal);
            }
            KlineSnapshot snapshot = new KlineSnapshot(
                    symbolId,
                    intervals[ordinal],
                    in.getLong(),
                    in.getLong(),
                    in.getLong(),
                    in.getLong(),
                    in.getLong(),
                    in.getLong(),
                    in.getLong(),
                    in.getLong());
            validate(snapshot);
            if (in.hasRemaining()) {
                throw new IllegalArgumentException(
                        "kline snapshot has trailing bytes: " + in.remaining());
            }
            return snapshot;
        } catch (BufferUnderflowException e) {
            throw new IllegalArgumentException("kline snapshot truncated", e);
        }
    }

    /** 是否为最新 K 线快照消息；仅检查魔数。 */
    public static boolean isSnapshot(byte[] payload) {
        return payload != null
                && payload.length >= MESSAGE_LENGTH
                && ((payload[0] & 0xFF) << 24
                        | (payload[1] & 0xFF) << 16
                        | (payload[2] & 0xFF) << 8
                        | (payload[3] & 0xFF)) == MAGIC;
    }

    private static void validate(KlineSnapshot snapshot) {
        if (snapshot == null) {
            throw new IllegalArgumentException("snapshot must not be null");
        }
        if (snapshot.openPrice() <= 0L || snapshot.highPrice() <= 0L
                || snapshot.lowPrice() <= 0L || snapshot.closePrice() <= 0L) {
            throw new IllegalArgumentException("kline prices must be > 0");
        }
        if (snapshot.volume() < 0L || snapshot.amount() < 0L || snapshot.tradeCount() < 0L) {
            throw new IllegalArgumentException(
                    "kline volume, amount and tradeCount must be >= 0");
        }
        if (snapshot.highPrice() < snapshot.lowPrice()) {
            throw new IllegalArgumentException("kline highPrice must be >= lowPrice");
        }
    }
}
