package com.exchange.account.wal;

import com.exchange.account.partition.AccountEngine;
import com.exchange.wal.WalCorruptionException;
import com.exchange.wal.WalRecord;
import com.exchange.wal.WalStateMachine;
import java.nio.ByteBuffer;

/**
 * Account module WAL adapter: serializes snapshots and applies account balance events.
 *
 * <p>WAL payloads are big-endian primitives; event types:
 * 1=freeze, 2=release, 3=settle (one account's explicit debit/credit pair).</p>
 */
public final class AccountStateMachine implements WalStateMachine {

    public static final int EVENT_FREEZE = 1;
    public static final int EVENT_RELEASE = 2;
    public static final int EVENT_SETTLE = 3;

    private static final int SNAPSHOT_VERSION = 2;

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
                    buffer.getInt(),
                    buffer.getLong());
            case EVENT_RELEASE -> engine.release(
                    buffer.getLong(),
                    buffer.getLong(),
                    buffer.getInt(),
                    buffer.getLong());
            case EVENT_SETTLE -> engine.settle(
                    buffer.getLong(),
                    buffer.getLong(),
                    buffer.getLong(),
                    buffer.getInt(),
                    buffer.getLong(),
                    buffer.getInt(),
                    buffer.getLong());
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

    /** 冻结：userId, orderId, accountId, amount。 */
    public static byte[] encodeFreeze(
            long userId, long orderId, int accountId, long amount) {
        return ByteBuffer.allocate(28)
                .putLong(userId)
                .putLong(orderId)
                .putInt(accountId)
                .putLong(amount)
                .array();
    }

    /** 释放：userId, orderId, accountId, amount。 */
    public static byte[] encodeRelease(long userId, long orderId, int accountId, long amount) {
        return ByteBuffer.allocate(28)
                .putLong(userId)
                .putLong(orderId)
                .putInt(accountId)
                .putLong(amount)
                .array();
    }

    /**
     * 单账户结算：userId, tradeId, orderId, debitAccountId, debitAmount, creditAccountId,
     * creditAmount。
     */
    public static byte[] encodeSettle(
            long userId,
            long tradeId,
            long orderId,
            int debitAccountId,
            long debitAmount,
            int creditAccountId,
            long creditAmount) {
        return ByteBuffer.allocate(48)
                .putLong(userId)
                .putLong(tradeId)
                .putLong(orderId)
                .putInt(debitAccountId)
                .putLong(debitAmount)
                .putInt(creditAccountId)
                .putLong(creditAmount)
                .array();
    }
}
