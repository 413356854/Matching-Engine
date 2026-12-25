package com.exchange.common.rpc;

import com.exchange.common.market.MarketDataTick;
import java.nio.BufferUnderflowException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;

/**
 * 行情队列（{@code marketdata-tick-aeron}，默认 Stream 1700）的单条聚合行情消息编解码。
 *
 * <pre>
 * message := magic:int("MDTK") | version:short(1) | slot:int | symbolId:int
 *            | timestampMicros:long
 *            | openPrice:long | highPrice:long | lowPrice:long | closePrice:long
 *            | totalQuantity:long | totalAmount:long | tradeCount:int
 * </pre>
 *
 * <p>{@code slot} 为产生该行情的 Order Slot。消息定长 {@value #MESSAGE_LENGTH} 字节，
 * 一条消息对应一个交易对在 Order update 线程一个入站批次内的聚合结果。</p>
 */
public final class MarketDataTickCodec {

    /** "MDTK"：Market Data Tick。 */
    public static final int MAGIC = 0x4D44544B;
    public static final short VERSION = 1;
    /** magic(4) + version(2) + slot(4) + symbolId(4) + 7 × long(56) + tradeCount(4)。 */
    public static final int MESSAGE_LENGTH =
            Integer.BYTES + Short.BYTES + Integer.BYTES + Integer.BYTES
                    + 7 * Long.BYTES + Integer.BYTES;

    private MarketDataTickCodec() {
    }

    public record Decoded(int slot, MarketDataTick tick) {

        public Decoded {
            if (slot < 0) {
                throw new IllegalArgumentException("slot must be >= 0");
            }
            if (tick == null) {
                throw new IllegalArgumentException("tick must not be null");
            }
        }
    }

    public static byte[] encode(int slot, MarketDataTick tick) {
        validate(slot, tick);
        byte[] bytes = new byte[MESSAGE_LENGTH];
        ByteBuffer out = ByteBuffer.wrap(bytes).order(ByteOrder.BIG_ENDIAN);
        out.putInt(MAGIC);
        out.putShort(VERSION);
        out.putInt(slot);
        out.putInt(tick.symbolId());
        out.putLong(tick.timestampMicros());
        out.putLong(tick.openPrice());
        out.putLong(tick.highPrice());
        out.putLong(tick.lowPrice());
        out.putLong(tick.closePrice());
        out.putLong(tick.totalQuantity());
        out.putLong(tick.totalAmount());
        out.putInt(tick.tradeCount());
        return bytes;
    }

    public static Decoded decode(byte[] payload) {
        if (payload == null || payload.length < MESSAGE_LENGTH) {
            throw new IllegalArgumentException(
                    "market data tick too short: "
                            + (payload == null ? 0 : payload.length));
        }
        if (payload.length != MESSAGE_LENGTH) {
            throw new IllegalArgumentException(
                    "invalid market data tick length: " + payload.length);
        }
        try {
            ByteBuffer in = ByteBuffer.wrap(payload).order(ByteOrder.BIG_ENDIAN);
            int magic = in.getInt();
            short version = in.getShort();
            if (magic != MAGIC) {
                throw new IllegalArgumentException(
                        "invalid market data tick magic: 0x" + Integer.toHexString(magic));
            }
            if (version != VERSION) {
                throw new IllegalArgumentException(
                        "unsupported market data tick version: " + version);
            }
            int slot = in.getInt();
            MarketDataTick tick = new MarketDataTick(
                    in.getInt(),
                    in.getLong(),
                    in.getLong(),
                    in.getLong(),
                    in.getLong(),
                    in.getLong(),
                    in.getLong(),
                    in.getLong(),
                    in.getInt());
            validate(slot, tick);
            if (in.hasRemaining()) {
                throw new IllegalArgumentException(
                        "market data tick has trailing bytes: " + in.remaining());
            }
            return new Decoded(slot, tick);
        } catch (BufferUnderflowException e) {
            throw new IllegalArgumentException("market data tick truncated", e);
        }
    }

    /** 是否为行情消息；仅检查魔数。 */
    public static boolean isTick(byte[] payload) {
        return payload != null
                && payload.length >= MESSAGE_LENGTH
                && ((payload[0] & 0xFF) << 24
                        | (payload[1] & 0xFF) << 16
                        | (payload[2] & 0xFF) << 8
                        | (payload[3] & 0xFF)) == MAGIC;
    }

    private static void validate(int slot, MarketDataTick tick) {
        if (slot < 0) {
            throw new IllegalArgumentException("slot must be >= 0: " + slot);
        }
        if (tick == null) {
            throw new IllegalArgumentException("tick must not be null");
        }
        if (tick.symbolId() <= 0) {
            throw new IllegalArgumentException(
                    "invalid market data symbolId: " + tick.symbolId());
        }
        if (tick.timestampMicros() <= 0L) {
            throw new IllegalArgumentException(
                    "invalid market data timestampMicros: " + tick.timestampMicros());
        }
        if (tick.openPrice() <= 0L || tick.highPrice() <= 0L
                || tick.lowPrice() <= 0L || tick.closePrice() <= 0L) {
            throw new IllegalArgumentException("market data prices must be > 0");
        }
        if (tick.highPrice() < tick.lowPrice()
                || tick.highPrice() < tick.openPrice()
                || tick.highPrice() < tick.closePrice()
                || tick.lowPrice() > tick.openPrice()
                || tick.lowPrice() > tick.closePrice()) {
            throw new IllegalArgumentException(
                    "invalid market data OHLC: open=" + tick.openPrice()
                            + " high=" + tick.highPrice()
                            + " low=" + tick.lowPrice()
                            + " close=" + tick.closePrice());
        }
        if (tick.totalQuantity() <= 0L) {
            throw new IllegalArgumentException(
                    "invalid market data totalQuantity: " + tick.totalQuantity());
        }
        if (tick.totalAmount() < 0L) {
            throw new IllegalArgumentException(
                    "invalid market data totalAmount: " + tick.totalAmount());
        }
        if (tick.tradeCount() <= 0) {
            throw new IllegalArgumentException(
                    "invalid market data tradeCount: " + tick.tradeCount());
        }
    }
}
