package com.exchange.order.matching.index;

/**
 * Primitive open-addressing hash index: orderId (long) -> order pool slot (int).
 * No boxing and no per-operation allocation on the hot path; resize happens only on growth.
 */
public final class OrderIndex {

    private static final long EMPTY = 0L;

    private long[] keys;
    private int[] slots;
    private int capacity;
    private int mask;
    private int size;

    public OrderIndex(int expectedSize) {
        int cap = nextPowerOfTwo(Math.max(16, expectedSize * 2));
        allocate(cap);
    }

    private void allocate(int cap) {
        capacity = cap;
        mask = cap - 1;
        keys = new long[cap];
        slots = new int[cap];
        java.util.Arrays.fill(slots, -1);
        size = 0;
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

    /** @return {@code true} if the key was new; {@code false} if it already existed. */
    public boolean put(long key, int slot) {
        if (key <= 0) {
            throw new IllegalArgumentException("orderId must be > 0: " + key);
        }
        if (slot < 0) {
            throw new IllegalArgumentException("slot must be >= 0: " + slot);
        }
        int index = findSlot(key);
        if (keys[index] == key) {
            slots[index] = slot;
            return false;
        }
        keys[index] = key;
        slots[index] = slot;
        size++;
        if (size * 2 >= capacity) {
            resize();
        }
        return true;
    }

    /**
     * 仅当 key 不存在时插入并返回 {@code true}；key 已存在时保持原 slot 不变并返回 {@code false}。
     * 供撮合入口用一次探测同时完成重复校验与插入。
     */
    public boolean putIfAbsent(long key, int slot) {
        if (key <= 0) {
            throw new IllegalArgumentException("orderId must be > 0: " + key);
        }
        if (slot < 0) {
            throw new IllegalArgumentException("slot must be >= 0: " + slot);
        }
        int index = findSlot(key);
        if (keys[index] == key) {
            return false;
        }
        keys[index] = key;
        slots[index] = slot;
        size++;
        if (size * 2 >= capacity) {
            resize();
        }
        return true;
    }

    /** @return slot or -1. */
    public int get(long key) {
        if (key <= 0) {
            return -1;
        }
        int index = indexOf(key);
        return index < 0 ? -1 : slots[index];
    }

    public boolean remove(long key) {
        if (key <= 0) {
            return false;
        }
        int index = indexOf(key);
        if (index < 0) {
            return false;
        }
        size--;
        eraseSlot(index);
        return true;
    }

    public boolean contains(long key) {
        return key > 0 && indexOf(key) >= 0;
    }

    public int size() {
        return size;
    }

    public int capacity() {
        return capacity;
    }

    private int findSlot(long key) {
        int index = hash(key) & mask;
        while (true) {
            long current = keys[index];
            if (current == EMPTY || current == key) {
                return index;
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

    /**
     * 删除槽位并做线性探测的 backward-shift 重排：删除后不留 TOMBSTONE，探测链长度只取决于
     * 当前活跃记录分布，避免长期增删导致墓碑累积、put/get 探测退化及无意义扩容。
     */
    private void eraseSlot(int hole) {
        int next = (hole + 1) & mask;
        while (keys[next] != EMPTY) {
            int ideal = hash(keys[next]) & mask;
            if (((hole - ideal) & mask) < ((next - ideal) & mask)) {
                keys[hole] = keys[next];
                slots[hole] = slots[next];
                hole = next;
            }
            next = (next + 1) & mask;
        }
        keys[hole] = EMPTY;
        slots[hole] = -1;
    }

    private void resize() {
        long[] oldKeys = keys;
        int[] oldSlots = slots;
        allocate(capacity * 2);
        for (int i = 0; i < oldKeys.length; i++) {
            long key = oldKeys[i];
            if (key > 0) {
                int index = findSlot(key);
                keys[index] = key;
                slots[index] = oldSlots[i];
                size++;
            }
        }
    }
}