package com.exchange.order.matching.orderpool;

/**
 * Fixed-capacity order slab with an int free list. All {@link Order} objects are allocated
 * in the constructor; acquire/release perform no allocation.
 */
public final class OrderPool {

    private final Order[] orders;
    private final int[] freeSlots;
    private final int capacity;
    private int freeTop;
    private int inUse;

    public OrderPool(int capacity) {
        if (capacity <= 0) {
            throw new IllegalArgumentException("capacity must be > 0: " + capacity);
        }
        this.capacity = capacity;
        this.orders = new Order[capacity];
        this.freeSlots = new int[capacity];
        for (int i = 0; i < capacity; i++) {
            orders[i] = new Order();
            freeSlots[i] = capacity - 1 - i;
        }
        this.freeTop = capacity;
    }

    /** @return order backed by a pool slot, or {@code null} when pool exhausted. */
    public Order acquire() {
        if (freeTop == 0) {
            return null;
        }
        int slot = freeSlots[--freeTop];
        Order order = orders[slot];
        order.reset();
        order.slot = slot;
        inUse++;
        return order;
    }

    /** Returns the slot to the free list. The order cannot be used afterwards. */
    public void release(int slot) {
        if (slot < 0 || slot >= capacity) {
            throw new IllegalArgumentException("invalid slot: " + slot);
        }
        if (inUse <= 0) {
            throw new IllegalStateException("release without acquire");
        }
        Order order = orders[slot];
        order.reset();
        order.slot = -1;
        freeSlots[freeTop++] = slot;
        inUse--;
    }

    public Order get(int slot) {
        if (slot < 0 || slot >= capacity) {
            throw new IllegalArgumentException("invalid slot: " + slot);
        }
        return orders[slot];
    }

    public int capacity() {
        return capacity;
    }

    public int inUse() {
        return inUse;
    }

    public int available() {
        return capacity - inUse;
    }
}