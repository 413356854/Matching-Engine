package com.exchange.order.matching.orderbook;

import com.exchange.common.market.Side;
import com.exchange.order.matching.orderpool.Order;
import com.exchange.order.matching.orderpool.OrderPool;

/**
 * Price-level book for a single symbol. All storage is pre-allocated; add/remove/fill only
 * touch primitive arrays and pool-linked order slots.
 *
 * <p>Bids are kept in descending price order, asks ascending. Orders inside a level are FIFO.</p>
 */
public final class OrderBook {

    private final OrderPool pool;
    private final PriceLevel[] levels;
    private final int[] freeLevelSlots;
    private final int[] bidLevelSlots;
    private final int[] askLevelSlots;
    private int freeTop;
    private int bidLevelCount;
    private int askLevelCount;
    /** 盘口变更版本号：每次入档、出档或撮合减量递增，供盘口快照判断是否需要发布。 */
    private long version;

    public OrderBook(OrderPool pool, int levelCapacity) {
        if (levelCapacity <= 0) {
            throw new IllegalArgumentException("levelCapacity must be > 0");
        }
        this.pool = pool;
        this.levels = new PriceLevel[levelCapacity];
        for (int i = 0; i < levelCapacity; i++) {
            levels[i] = new PriceLevel();
        }
        this.freeLevelSlots = new int[levelCapacity];
        for (int i = 0; i < levelCapacity; i++) {
            freeLevelSlots[i] = levelCapacity - 1 - i;
        }
        this.freeTop = levelCapacity;
        this.bidLevelSlots = new int[levelCapacity];
        this.askLevelSlots = new int[levelCapacity];
    }

    public boolean addOrder(Order order) {
        boolean bid = isBid(order);
        int[] map = bid ? bidLevelSlots : askLevelSlots;
        int count = bid ? bidLevelCount : askLevelCount;
        int pos = insertPosition(bid, map, count, order.price);
        if (pos < count) {
            int levelSlot = map[pos];
            PriceLevel level = levels[levelSlot];
            if (level.price == order.price) {
                appendToLevel(level, order, levelSlot);
                version++;
                return true;
            }
        }
        if (freeTop == 0) {
            return false;
        }
        int levelSlot = freeLevelSlots[--freeTop];
        PriceLevel level = levels[levelSlot];
        level.reset(order.price);
        System.arraycopy(map, pos, map, pos + 1, count - pos);
        map[pos] = levelSlot;
        if (bid) {
            bidLevelCount++;
        } else {
            askLevelCount++;
        }
        appendToLevel(level, order, levelSlot);
        version++;
        return true;
    }

    public void removeOrder(Order order) {
        int levelSlot = order.levelSlot;
        if (levelSlot < 0) {
            return;
        }
        PriceLevel level = levels[levelSlot];
        level.totalQuantity -= order.remainingQuantity();
        version++;
        if (order.prevSlot >= 0) {
            pool.get(order.prevSlot).nextSlot = order.nextSlot;
        } else {
            level.headOrderSlot = order.nextSlot;
        }
        if (order.nextSlot >= 0) {
            pool.get(order.nextSlot).prevSlot = order.prevSlot;
        } else {
            level.tailOrderSlot = order.prevSlot;
        }
        level.orderCount--;
        order.levelSlot = -1;
        order.prevSlot = -1;
        order.nextSlot = -1;
        if (level.orderCount == 0) {
            removeEmptyLevel(levelSlot, level.price, isBid(order));
        }
    }

    /** Applies a maker fill: reduces level quantity and removes the order when completely filled. */
    public void fillOrder(Order order, long fillQuantity) {
        if (fillQuantity <= 0) {
            throw new IllegalArgumentException("fillQuantity must be > 0");
        }
        if (order.remainingQuantity() < fillQuantity) {
            throw new IllegalArgumentException("over-fill");
        }
        int levelSlot = order.levelSlot;
        if (levelSlot >= 0) {
            levels[levelSlot].totalQuantity -= fillQuantity;
            version++;
        }
        order.filledQuantity += fillQuantity;
        if (order.remainingQuantity() == 0) {
            removeOrder(order);
        }
    }

    private void appendToLevel(PriceLevel level, Order order, int levelSlot) {
        order.levelSlot = levelSlot;
        order.nextSlot = -1;
        if (level.orderCount == 0) {
            order.prevSlot = -1;
            level.headOrderSlot = order.slot;
            level.tailOrderSlot = order.slot;
        } else {
            Order tail = pool.get(level.tailOrderSlot);
            tail.nextSlot = order.slot;
            order.prevSlot = tail.slot;
            level.tailOrderSlot = order.slot;
        }
        level.orderCount++;
        level.totalQuantity += order.remainingQuantity();
    }

    private void removeEmptyLevel(int levelSlot, long price, boolean bid) {
        int[] map = bid ? bidLevelSlots : askLevelSlots;
        int count = bid ? bidLevelCount : askLevelCount;
        int pos = levelIndex(bid, map, count, price);
        if (pos >= 0) {
            System.arraycopy(map, pos + 1, map, pos, count - pos - 1);
        }
        if (bid) {
            bidLevelCount--;
        } else {
            askLevelCount--;
        }
        levels[levelSlot].reset(0L);
        freeLevelSlots[freeTop++] = levelSlot;
    }

    private int insertPosition(boolean bid, int[] map, int count, long price) {
        int lo = 0;
        int hi = count;
        while (lo < hi) {
            int mid = (lo + hi) >>> 1;
            long levelPrice = levels[map[mid]].price;
            boolean moveRight = bid ? levelPrice > price : levelPrice < price;
            if (moveRight) {
                lo = mid + 1;
            } else {
                hi = mid;
            }
        }
        return lo;
    }

    private int levelIndex(boolean bid, int[] map, int count, long price) {
        int lo = 0;
        int hi = count - 1;
        while (lo <= hi) {
            int mid = (lo + hi) >>> 1;
            long levelPrice = levels[map[mid]].price;
            if (levelPrice == price) {
                return mid;
            }
            boolean moveRight = bid ? levelPrice > price : levelPrice < price;
            if (moveRight) {
                lo = mid + 1;
            } else {
                hi = mid - 1;
            }
        }
        return -1;
    }

    private static boolean isBid(Order order) {
        return order.side == Side.BUY.code();
    }

    public PriceLevel bestBidLevel() {
        return bidLevelCount == 0 ? null : levels[bidLevelSlots[0]];
    }

    public PriceLevel bestAskLevel() {
        return askLevelCount == 0 ? null : levels[askLevelSlots[0]];
    }

    public long bestBidPrice() {
        return bidLevelCount == 0 ? -1L : levels[bidLevelSlots[0]].price;
    }

    public long bestAskPrice() {
        return askLevelCount == 0 ? -1L : levels[askLevelSlots[0]].price;
    }

    public long bestBidQuantity() {
        return bidLevelCount == 0 ? 0L : levels[bidLevelSlots[0]].totalQuantity;
    }

    public long bestAskQuantity() {
        return askLevelCount == 0 ? 0L : levels[askLevelSlots[0]].totalQuantity;
    }

    public int bidLevelCount() {
        return bidLevelCount;
    }

    public int askLevelCount() {
        return askLevelCount;
    }

    public long bidPriceAt(int index) {
        checkLevelIndex(index, bidLevelCount);
        return levels[bidLevelSlots[index]].price;
    }

    public long bidQuantityAt(int index) {
        checkLevelIndex(index, bidLevelCount);
        return levels[bidLevelSlots[index]].totalQuantity;
    }

    public int bidOrderCountAt(int index) {
        checkLevelIndex(index, bidLevelCount);
        return levels[bidLevelSlots[index]].orderCount;
    }

    public long askPriceAt(int index) {
        checkLevelIndex(index, askLevelCount);
        return levels[askLevelSlots[index]].price;
    }

    public long askQuantityAt(int index) {
        checkLevelIndex(index, askLevelCount);
        return levels[askLevelSlots[index]].totalQuantity;
    }

    public int askOrderCountAt(int index) {
        checkLevelIndex(index, askLevelCount);
        return levels[askLevelSlots[index]].orderCount;
    }

    /** Iterates all resting orders in book priority order (bids best-to-worst, asks best-to-worst). */
    public void forEachOrder(java.util.function.Consumer<Order> consumer) {
        for (int level = 0; level < bidLevelCount; level++) {
            int slot = levels[bidLevelSlots[level]].headOrderSlot;
            while (slot >= 0) {
                Order order = pool.get(slot);
                consumer.accept(order);
                slot = order.nextSlot;
            }
        }
        for (int level = 0; level < askLevelCount; level++) {
            int slot = levels[askLevelSlots[level]].headOrderSlot;
            while (slot >= 0) {
                Order order = pool.get(slot);
                consumer.accept(order);
                slot = order.nextSlot;
            }
        }
    }

    public int levelCapacity() {
        return levels.length;
    }

    /** 盘口变更版本号（入档 / 出档 / 撮合减量都会递增）。 */
    public long version() {
        return version;
    }

    private static void checkLevelIndex(int index, int count) {
        if (index < 0 || index >= count) {
            throw new IndexOutOfBoundsException("level index " + index + " of " + count);
        }
    }
}