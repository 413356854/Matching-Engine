package com.exchange.account.freeze;

import com.exchange.account.idempotency.LongIntMap;

/** Fixed-capacity freeze records keyed by orderId (single-writer). */
public final class OrderFreezeBook {

    private final FreezeRecord[] records;
    private final int[] freeSlots;
    private final LongIntMap orderToSlot;
    private int freeTop;

    public OrderFreezeBook(int capacity) {
        if (capacity <= 0) {
            throw new IllegalArgumentException("capacity must be > 0");
        }
        this.records = new FreezeRecord[capacity];
        this.freeSlots = new int[capacity];
        for (int i = 0; i < capacity; i++) {
            records[i] = new FreezeRecord();
            freeSlots[i] = capacity - 1 - i;
        }
        this.freeTop = capacity;
        this.orderToSlot = new LongIntMap(capacity);
    }

    /** @return existing record or {@code null}. */
    public FreezeRecord find(long orderId) {
        int slot = orderToSlot.get(orderId);
        return slot < 0 ? null : records[slot];
    }

    /** @return allocated record or {@code null} when capacity is exhausted. */
    public FreezeRecord allocate(long orderId, long freezeId, int assetId, long amount) {
        if (freeTop == 0) {
            return null;
        }
        int slot = freeSlots[--freeTop];
        FreezeRecord record = records[slot];
        record.reset();
        record.orderId = orderId;
        record.freezeId = freezeId;
        record.assetId = assetId;
        record.frozenAmount = amount;
        record.remainingFrozen = amount;
        record.active = true;
        orderToSlot.put(orderId, slot);
        return record;
    }

    public void remove(long orderId) {
        int slot = orderToSlot.get(orderId);
        if (slot < 0) {
            return;
        }
        orderToSlot.remove(orderId);
        records[slot].reset();
        freeSlots[freeTop++] = slot;
    }

    public int activeRecords() {
        return orderToSlot.size();
    }

    public void forEachActive(java.util.function.Consumer<FreezeRecord> consumer) {
        for (FreezeRecord record : records) {
            if (record.active) {
                consumer.accept(record);
            }
        }
    }

    /** Restores a freeze record from a snapshot (no balance checks). */
    public void restoreRecord(
            long orderId, long freezeId, int assetId, long frozenAmount, long remainingFrozen) {
        FreezeRecord record = allocate(orderId, freezeId, assetId, frozenAmount);
        if (record == null) {
            throw new IllegalStateException("freeze book capacity exceeded during restore");
        }
        record.remainingFrozen = remainingFrozen;
    }
}