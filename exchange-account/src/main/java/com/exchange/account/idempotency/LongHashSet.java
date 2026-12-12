package com.exchange.account.idempotency;

/** Primitive open-addressing set for long keys (> 0), used for freeze/leg idempotency. */
public final class LongHashSet {

    private static final long EMPTY = 0L;
    private static final long TOMBSTONE = -1L;

    private long[] keys;
    private int capacity;
    private int mask;
    private int size;
    private int usedSlots;

    public LongHashSet(int expectedSize) {
        allocate(nextPowerOfTwo(Math.max(16, expectedSize * 2)));
    }

    private void allocate(int cap) {
        capacity = cap;
        mask = cap - 1;
        keys = new long[cap];
        size = 0;
        usedSlots = 0;
    }

    private static int nextPowerOfTwo(int value) {
        int v = value - 1;
        v |= v >>> 1;
        v |= v >>> 2;
        v |= v >>> 4;
        v |= v >>> 8;
        v |= v >>> 16;
        return v + 1;
    }

    /** @return true if added; false if already present. */
    public boolean add(long key) {
        if (key <= 0L) {
            throw new IllegalArgumentException("key must be > 0: " + key);
        }
        int index = findSlot(key);
        if (keys[index] == key) {
            return false;
        }
        if (keys[index] == EMPTY) {
            usedSlots++;
        }
        keys[index] = key;
        size++;
        if (usedSlots * 2 >= capacity) {
            resize();
        }
        return true;
    }

    public boolean contains(long key) {
        if (key <= 0L) {
            return false;
        }
        int index = hash(key) & mask;
        while (true) {
            long current = keys[index];
            if (current == EMPTY) {
                return false;
            }
            if (current == key) {
                return true;
            }
            index = (index + 1) & mask;
        }
    }

    public int size() {
        return size;
    }

    public void forEachLong(java.util.function.LongConsumer consumer) {
        for (long key : keys) {
            if (key > 0L) {
                consumer.accept(key);
            }
        }
    }

    public int capacity() {
        return capacity;
    }

    private int findSlot(long key) {
        int index = hash(key) & mask;
        int firstTombstone = -1;
        while (true) {
            long current = keys[index];
            if (current == EMPTY) {
                return firstTombstone >= 0 ? firstTombstone : index;
            }
            if (current == key) {
                return index;
            }
            if (current == TOMBSTONE && firstTombstone < 0) {
                firstTombstone = index;
            }
            index = (index + 1) & mask;
        }
    }

    private static int hash(long key) {
        long h = key * 0x9E3779B97F4A7C15L;
        return (int) (h ^ (h >>> 32));
    }

    private void resize() {
        long[] oldKeys = keys;
        allocate(capacity * 2);
        for (long key : oldKeys) {
            if (key > 0L) {
                int index = findSlot(key);
                keys[index] = key;
                usedSlots++;
                size++;
            }
        }
    }
}