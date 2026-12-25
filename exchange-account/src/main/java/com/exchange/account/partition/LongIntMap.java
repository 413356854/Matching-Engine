package com.exchange.account.partition;

import java.util.Arrays;

/** Primitive open-addressing map: long key (> 0) -> int value (>= 0), used for account routing. */
final class LongIntMap {

    private static final long EMPTY = 0L;
    private static final long TOMBSTONE = -1L;

    private long[] keys;
    private int[] values;
    private int capacity;
    private int mask;
    private int size;
    private int usedSlots;

    public LongIntMap(int expectedSize) {
        allocate(nextPowerOfTwo(Math.max(16, expectedSize * 2)));
    }

    private void allocate(int cap) {
        capacity = cap;
        mask = cap - 1;
        keys = new long[cap];
        values = new int[cap];
        Arrays.fill(values, -1);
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

    public boolean put(long key, int value) {
        if (key <= 0L) {
            throw new IllegalArgumentException("key must be > 0: " + key);
        }
        if (value < 0) {
            throw new IllegalArgumentException("value must be >= 0: " + value);
        }
        int index = findSlot(key);
        if (keys[index] == key) {
            values[index] = value;
            return false;
        }
        if (keys[index] == EMPTY) {
            usedSlots++;
        }
        keys[index] = key;
        values[index] = value;
        size++;
        if (usedSlots * 2 >= capacity) {
            resize();
        }
        return true;
    }

    /** @return value or -1. */
    public int get(long key) {
        if (key <= 0L) {
            return -1;
        }
        int index = indexOf(key);
        return index < 0 ? -1 : values[index];
    }

    public boolean remove(long key) {
        if (key <= 0L) {
            return false;
        }
        int index = indexOf(key);
        if (index < 0) {
            return false;
        }
        keys[index] = TOMBSTONE;
        values[index] = -1;
        size--;
        return true;
    }

    public int size() {
        return size;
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

    private int indexOf(long key) {
        int index = hash(key) & mask;
        while (true) {
            long current = keys[index];
            if (current == EMPTY) {
                return -1;
            }
            if (current == key) {
                return index;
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
        int[] oldValues = values;
        allocate(capacity * 2);
        for (int i = 0; i < oldKeys.length; i++) {
            long key = oldKeys[i];
            if (key > 0L) {
                int index = findSlot(key);
                keys[index] = key;
                values[index] = oldValues[i];
                usedSlots++;
                size++;
            }
        }
    }
}
