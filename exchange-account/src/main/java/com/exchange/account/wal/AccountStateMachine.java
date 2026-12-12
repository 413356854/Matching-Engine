package com.exchange.account.wal;

import com.exchange.account.partition.AccountEngine;
import com.exchange.common.market.Side;
import com.exchange.wal.WalCorruptionException;
import com.exchange.wal.WalRecord;
import com.exchange.wal.WalStateMachine;
import java.nio.ByteBuffer;

/**
 * Account module WAL adapter: serializes engine snapshots and applies account WAL events.
 *
 * <p>WAL payloads are big-endian primitives; event types:
 * 1=freeze, 2=release-order, 3=settle-leg, 4=settle-trade (high-level convenience).</p>
 */
public final class AccountStateMachine implements WalStateMachine {

    public static final int EVENT_FREEZE = 1;
    public static final int EVENT_RELEASE = 2;
    public static final int EVENT_SETTLE_LEG = 3;
    public static final int EVENT_SETTLE_TRADE = 4;

    private static final int SNAPSHOT_VERSION = 1;

    private final AccountEngine engine;
    private long lastSequence;

    public AccountStateMachine(AccountEngine engine) {
        this.engine = engine;
    }

    @Override
    public void restore(byte[] snapshotPayload) {
        ByteBuffer buffer = ByteBuffer.wrap(snapshotPayload);
        int version = buffer.getInt();
        if (version != SNAPSHOT_VERSION) {
            throw new WalCorruptionException("unsupported account WAL snapshot version: " + version);
        }
        lastSequence = buffer.getLong();
        int engineLength = buffer.getInt();
        if (engineLength < 0 || buffer.remaining() != engineLength) {
            throw new WalCorruptionException("invalid account engine snapshot length");
        }
        byte[] engineSnapshot = new byte[engineLength];
        buffer.get(engineSnapshot);
        engine.restoreSnapshot(engineSnapshot);
    }

    @Override
    public void apply(WalRecord record) {
        ByteBuffer buffer = ByteBuffer.wrap(record.payload());
        switch (record.eventType()) {
            case EVENT_FREEZE -> engine.freeze(
                    buffer.getLong(),
                    buffer.getLong(),
                    buffer.getLong(),
                    buffer.getInt(),
                    buffer.getLong());
            case EVENT_RELEASE -> engine.releaseOrder(buffer.getLong(), buffer.getLong());
            case EVENT_SETTLE_LEG -> engine.account(buffer.getLong())
                    .settleLeg(
                            buffer.getLong(),
                            buffer.get(),
                            buffer.getLong(),
                            buffer.getInt(),
                            buffer.getLong());
            case EVENT_SETTLE_TRADE -> engine.settleTrade(
                    buffer.getLong(),
                    buffer.getInt(),
                    buffer.getLong(),
                    buffer.getLong(),
                    buffer.getLong(),
                    buffer.getLong(),
                    buffer.getLong(),
                    buffer.getLong(),
                    buffer.get());
            default -> throw new WalCorruptionException(
                    "unknown account WAL event type: " + record.eventType());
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

    public AccountEngine engine() {
        return engine;
    }

    public static byte[] encodeFreeze(
            long accountId, long orderId, long freezeId, int assetId, long amount) {
        return ByteBuffer.allocate(36)
                .putLong(accountId)
                .putLong(orderId)
                .putLong(freezeId)
                .putInt(assetId)
                .putLong(amount)
                .array();
    }

    public static byte[] encodeRelease(long accountId, long orderId) {
        return ByteBuffer.allocate(16).putLong(accountId).putLong(orderId).array();
    }

    public static byte[] encodeSettleLeg(
            long accountId, long tradeId, byte legType, long orderId, int assetId, long amount) {
        return ByteBuffer.allocate(37)
                .putLong(accountId)
                .putLong(tradeId)
                .put(legType)
                .putLong(orderId)
                .putInt(assetId)
                .putLong(amount)
                .array();
    }

    public static byte[] encodeSettleTrade(
            long tradeId,
            int symbolId,
            long takerOrderId,
            long makerOrderId,
            long takerAccountId,
            long makerAccountId,
            long price,
            long quantity,
            byte takerSide) {
        return ByteBuffer.allocate(61)
                .putLong(tradeId)
                .putInt(symbolId)
                .putLong(takerOrderId)
                .putLong(makerOrderId)
                .putLong(takerAccountId)
                .putLong(makerAccountId)
                .putLong(price)
                .putLong(quantity)
                .put(takerSide)
                .array();
    }
}