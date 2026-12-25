package com.exchange.order.wal;

import com.exchange.order.matching.engine.MatchingEngine;
import com.exchange.order.matching.engine.TradeSink;
import com.exchange.wal.WalCorruptionException;
import com.exchange.wal.WalRecord;
import com.exchange.wal.WalStateMachine;
import java.nio.ByteBuffer;

/**
 * Order module WAL adapter: snapshot/restore for one symbol's matching engine and replay of
 * NewOrder/CancelOrder/ModifyOrder events.
 *
 * <p>WAL payloads are big-endian primitives; event types: 1=new, 2=cancel, 3=modify.</p>
 */
public final class OrderStateMachine implements WalStateMachine {

    public static final int EVENT_NEW_ORDER = 1;
    public static final int EVENT_CANCEL_ORDER = 2;
    public static final int EVENT_MODIFY_ORDER = 3;
    /** 市价单（IOC）：payload = orderId, userId, quantity, budget, side。 */
    public static final int EVENT_NEW_MARKET_ORDER = 4;

    private static final int SNAPSHOT_VERSION = 1;

    private final int symbolId;
    private final int orderCapacity;
    private final int levelCapacity;
    private final TradeSink tradeSink;
    private MatchingEngine engine;
    private long lastSequence;

    public OrderStateMachine(
            int symbolId, int orderCapacity, int levelCapacity, TradeSink tradeSink) {
        this.symbolId = symbolId;
        this.orderCapacity = orderCapacity;
        this.levelCapacity = levelCapacity;
        this.tradeSink = tradeSink;
        this.engine = new MatchingEngine(symbolId, orderCapacity, levelCapacity, tradeSink);
    }

    @Override
    public void restore(byte[] snapshotPayload) {
        ByteBuffer buffer = ByteBuffer.wrap(snapshotPayload);
        int version = buffer.getInt();
        if (version != SNAPSHOT_VERSION) {
            throw new WalCorruptionException("unsupported order WAL snapshot version: " + version);
        }
        lastSequence = buffer.getLong();
        int engineLength = buffer.getInt();
        if (engineLength < 0 || buffer.remaining() != engineLength) {
            throw new WalCorruptionException("invalid matching engine snapshot length");
        }
        byte[] engineSnapshot = new byte[engineLength];
        buffer.get(engineSnapshot);
        engine = MatchingEngine.fromSnapshot(engineSnapshot, tradeSink);
    }

    @Override
    public void apply(WalRecord record) {
        ByteBuffer buffer = ByteBuffer.wrap(record.payload());
        switch (record.eventType()) {
            case EVENT_NEW_ORDER -> engine.submitLimit(
                    buffer.getLong(),
                    buffer.getLong(),
                    buffer.getLong(),
                    buffer.getLong(),
                    buffer.get());
            case EVENT_CANCEL_ORDER -> engine.cancel(buffer.getLong());
            case EVENT_MODIFY_ORDER -> engine.modify(
                    buffer.getLong(), buffer.getLong(), buffer.getLong());
            case EVENT_NEW_MARKET_ORDER -> {
                long orderId = buffer.getLong();
                long userId = buffer.getLong();
                long quantity = buffer.getLong();
                long budget = buffer.getLong();
                byte side = buffer.get();
                engine.submitMarket(orderId, userId, quantity, side, budget);
            }
            default -> throw new WalCorruptionException(
                    "unknown order WAL event type: " + record.eventType());
        }
        lastSequence = record.sequence();
    }

    @Override
    public byte[] snapshotPayload() {
        byte[] engineSnapshot = engine.snapshotPayload();
        ByteBuffer buffer = ByteBuffer.allocate(4 + 8 + 4 + engineSnapshot.length);
        buffer.putInt(SNAPSHOT_VERSION)
                .putLong(lastSequence)
                .putInt(engineSnapshot.length)
                .put(engineSnapshot);
        return buffer.array();
    }

    @Override
    public long lastSequence() {
        return lastSequence;
    }

    public MatchingEngine engine() {
        return engine;
    }

    public static byte[] encodeNewOrder(
            long orderId, long userId, long price, long quantity, byte side) {
        return ByteBuffer.allocate(33)
                .putLong(orderId)
                .putLong(userId)
                .putLong(price)
                .putLong(quantity)
                .put(side)
                .array();
    }

    public static byte[] encodeCancelOrder(long orderId) {
        return ByteBuffer.allocate(8).putLong(orderId).array();
    }

    public static byte[] encodeModifyOrder(long orderId, long price, long quantity) {
        return ByteBuffer.allocate(24).putLong(orderId).putLong(price).putLong(quantity).array();
    }

    public static byte[] encodeMarketOrder(
            long orderId, long userId, long quantity, long budget, byte side) {
        return ByteBuffer.allocate(33)
                .putLong(orderId)
                .putLong(userId)
                .putLong(quantity)
                .putLong(budget)
                .put(side)
                .array();
    }
}