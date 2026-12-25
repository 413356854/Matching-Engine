package com.exchange.common.rpc;

import com.exchange.common.market.OrderBookSnapshot;
import java.nio.BufferUnderflowException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.ArrayList;
import java.util.List;

/**
 * 盘口快照队列（{@code orderbook-aeron}，默认 Stream 1800）的消息编解码。
 *
 * <pre>
 * message := magic:int("OBSN") | version:short(1) | slot:int | symbolId:int
 *            | bookVersion:long | timestampMicros:long
 *            | bidCount:int | askCount:int
 *            | bidCount × (price:long | quantity:long | orderCount:int)
 *            | askCount × (price:long | quantity:long | orderCount:int)
 * </pre>
 *
 * <p>消息由 Order Slot update 线程在批次撮合结束后生成：遍历本 Slot 中盘口版本发生变化的
 * 交易对，读取前 N 档价格 / 档位总数量后逐交易对发送一条。买盘按价格降序、卖盘按价格升序。
 * 单条消息在档位数较大时可能超过 Aeron 单 fragment 上限，消费端必须使用
 * {@code FragmentAssembler} 重组。</p>
 */
public final class OrderBookSnapshotCodec {

    /** "OBSN"：Order Book Snapshot。 */
    public static final int MAGIC = 0x4F42534E;
    public static final short VERSION = 1;
    /** magic(4) + version(2) + slot(4) + symbolId(4) + 2 × long(16) + 2 × int(8)。 */
    public static final int HEADER_LENGTH =
            Integer.BYTES + Short.BYTES + Integer.BYTES + Integer.BYTES
                    + 2 * Long.BYTES + 2 * Integer.BYTES;
    /** 单档：price(8) + quantity(8) + orderCount(4)。 */
    public static final int LEVEL_LENGTH = 2 * Long.BYTES + Integer.BYTES;
    /** 单条消息允许的最大单边档位数，防止损坏消息导致超大分配。 */
    public static final int MAX_LEVELS_PER_SIDE = 10_000;

    private OrderBookSnapshotCodec() {
    }

    public record Decoded(int slot, OrderBookSnapshot snapshot) {

        public Decoded {
            if (slot < 0) {
                throw new IllegalArgumentException("slot must be >= 0");
            }
            if (snapshot == null) {
                throw new IllegalArgumentException("snapshot must not be null");
            }
        }
    }

    public static byte[] encode(int slot, OrderBookSnapshot snapshot) {
        validate(slot, snapshot);
        int bidCount = snapshot.bids().size();
        int askCount = snapshot.asks().size();
        int length = HEADER_LENGTH + (bidCount + askCount) * LEVEL_LENGTH;
        byte[] bytes = new byte[length];
        ByteBuffer out = ByteBuffer.wrap(bytes).order(ByteOrder.BIG_ENDIAN);
        out.putInt(MAGIC);
        out.putShort(VERSION);
        out.putInt(slot);
        out.putInt(snapshot.symbolId());
        out.putLong(snapshot.version());
        out.putLong(snapshot.timestampMicros());
        out.putInt(bidCount);
        out.putInt(askCount);
        writeLevels(out, snapshot.bids());
        writeLevels(out, snapshot.asks());
        return bytes;
    }

    public static Decoded decode(byte[] payload) {
        if (payload == null || payload.length < HEADER_LENGTH) {
            throw new IllegalArgumentException(
                    "order book snapshot too short: "
                            + (payload == null ? 0 : payload.length));
        }
        try {
            ByteBuffer in = ByteBuffer.wrap(payload).order(ByteOrder.BIG_ENDIAN);
            int magic = in.getInt();
            short version = in.getShort();
            if (magic != MAGIC) {
                throw new IllegalArgumentException(
                        "invalid order book snapshot magic: 0x" + Integer.toHexString(magic));
            }
            if (version != VERSION) {
                throw new IllegalArgumentException(
                        "unsupported order book snapshot version: " + version);
            }
            int slot = in.getInt();
            int symbolId = in.getInt();
            long bookVersion = in.getLong();
            long timestampMicros = in.getLong();
            int bidCount = in.getInt();
            int askCount = in.getInt();
            if (bidCount < 0 || bidCount > MAX_LEVELS_PER_SIDE
                    || askCount < 0 || askCount > MAX_LEVELS_PER_SIDE) {
                throw new IllegalArgumentException(
                        "invalid order book level counts: bids=" + bidCount
                                + " asks=" + askCount);
            }
            long expectedLength = HEADER_LENGTH
                    + (long) (bidCount + askCount) * LEVEL_LENGTH;
            if (payload.length != expectedLength) {
                throw new IllegalArgumentException(
                        "invalid order book snapshot length: expected=" + expectedLength
                                + " actual=" + payload.length);
            }
            List<OrderBookSnapshot.Level> bids = readLevels(in, bidCount);
            List<OrderBookSnapshot.Level> asks = readLevels(in, askCount);
            if (in.hasRemaining()) {
                throw new IllegalArgumentException(
                        "order book snapshot has trailing bytes: " + in.remaining());
            }
            OrderBookSnapshot snapshot = new OrderBookSnapshot(
                    symbolId, bookVersion, timestampMicros, bids, asks);
            validate(slot, snapshot);
            return new Decoded(slot, snapshot);
        } catch (BufferUnderflowException e) {
            throw new IllegalArgumentException("order book snapshot truncated", e);
        }
    }

    /** 是否为盘口快照消息；仅检查魔数。 */
    public static boolean isSnapshot(byte[] payload) {
        return payload != null
                && payload.length >= HEADER_LENGTH
                && ((payload[0] & 0xFF) << 24
                        | (payload[1] & 0xFF) << 16
                        | (payload[2] & 0xFF) << 8
                        | (payload[3] & 0xFF)) == MAGIC;
    }

    private static void writeLevels(
            ByteBuffer out, List<OrderBookSnapshot.Level> levels) {
        for (OrderBookSnapshot.Level level : levels) {
            out.putLong(level.price());
            out.putLong(level.quantity());
            out.putInt(level.orderCount());
        }
    }

    private static List<OrderBookSnapshot.Level> readLevels(ByteBuffer in, int count) {
        if (count == 0) {
            return List.of();
        }
        List<OrderBookSnapshot.Level> levels = new ArrayList<>(count);
        for (int i = 0; i < count; i++) {
            long price = in.getLong();
            long quantity = in.getLong();
            int orderCount = in.getInt();
            levels.add(new OrderBookSnapshot.Level(price, quantity, orderCount));
        }
        return levels;
    }

    private static void validate(int slot, OrderBookSnapshot snapshot) {
        if (slot < 0) {
            throw new IllegalArgumentException("slot must be >= 0");
        }
        if (snapshot == null) {
            throw new IllegalArgumentException("snapshot must not be null");
        }
        if (snapshot.symbolId() <= 0) {
            throw new IllegalArgumentException("symbolId must be > 0");
        }
        if (snapshot.bids().size() > MAX_LEVELS_PER_SIDE
                || snapshot.asks().size() > MAX_LEVELS_PER_SIDE) {
            throw new IllegalArgumentException(
                    "order book level counts exceed " + MAX_LEVELS_PER_SIDE);
        }
    }
}
