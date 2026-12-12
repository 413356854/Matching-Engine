package com.exchange.order.matching.reference;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

/**
 * Simple, allocation-friendly reference implementation used by differential tests.
 * Semantics intentionally mirror {@code MatchingEngine}:
 * limit orders only, price-time priority, maker-price trades,
 * modify = remove + restore priority + re-match as taker.
 */
public final class ReferenceMatchingEngine {

    public record RefTrade(long price, long quantity, long takerOrderId, long makerOrderId, byte takerSide) {
    }

    private static final class RefOrder {
        long orderId;
        long accountId;
        long price;
        long quantity;
        long filled;
        byte side;

        long remaining() {
            return quantity - filled;
        }
    }

    private final int symbolId;
    private final TreeMap<Long, ArrayDeque<RefOrder>> bids = new TreeMap<>(Comparator.reverseOrder());
    private final TreeMap<Long, ArrayDeque<RefOrder>> asks = new TreeMap<>();
    private final HashMap<Long, RefOrder> orders = new HashMap<>();
    private final ArrayList<RefTrade> trades = new ArrayList<>();

    public ReferenceMatchingEngine(int symbolId) {
        this.symbolId = symbolId;
    }

    public boolean submit(long orderId, long accountId, long price, long quantity, byte side) {
        if (orderId <= 0L || accountId <= 0L || price <= 0L || quantity <= 0L
                || (side != 0 && side != 1)) {
            return false;
        }
        if (orders.containsKey(orderId)) {
            return false;
        }
        RefOrder order = new RefOrder();
        order.orderId = orderId;
        order.accountId = accountId;
        order.price = price;
        order.quantity = quantity;
        order.side = side;
        orders.put(orderId, order);
        match(order);
        if (order.remaining() > 0L) {
            addToBook(order);
        } else {
            orders.remove(orderId);
        }
        return true;
    }

    public boolean cancel(long orderId) {
        RefOrder order = orders.remove(orderId);
        if (order == null) {
            return false;
        }
        removeFromBook(order);
        return true;
    }

    public boolean modify(long orderId, long newPrice, long newQuantity) {
        RefOrder order = orders.get(orderId);
        if (order == null) {
            return false;
        }
        if (newPrice <= 0L || newQuantity <= 0L || newQuantity <= order.filled) {
            return false;
        }
        if (newPrice == order.price && newQuantity == order.quantity) {
            return true;
        }
        removeFromBook(order);
        order.price = newPrice;
        order.quantity = newQuantity;
        match(order);
        if (order.remaining() > 0L) {
            addToBook(order);
        } else {
            orders.remove(orderId);
        }
        return true;
    }

    private void match(RefOrder taker) {
        boolean buy = taker.side == 0;
        TreeMap<Long, ArrayDeque<RefOrder>> opposite = buy ? asks : bids;
        while (taker.remaining() > 0L) {
            Map.Entry<Long, ArrayDeque<RefOrder>> entry = opposite.firstEntry();
            if (entry == null) {
                return;
            }
            long bestPrice = entry.getKey();
            if (buy ? taker.price < bestPrice : taker.price > bestPrice) {
                return;
            }
            ArrayDeque<RefOrder> queue = entry.getValue();
            RefOrder maker = queue.peekFirst();
            long fill = Math.min(taker.remaining(), maker.remaining());
            trades.add(new RefTrade(maker.price, fill, taker.orderId, maker.orderId, taker.side));
            taker.filled += fill;
            maker.filled += fill;
            if (maker.remaining() == 0L) {
                queue.pollFirst();
                orders.remove(maker.orderId);
            }
            if (queue.isEmpty()) {
                opposite.remove(bestPrice);
            }
        }
    }

    private void addToBook(RefOrder order) {
        book(order.side).computeIfAbsent(order.price, price -> new ArrayDeque<>()).addLast(order);
    }

    private void removeFromBook(RefOrder order) {
        TreeMap<Long, ArrayDeque<RefOrder>> book = book(order.side);
        ArrayDeque<RefOrder> queue = book.get(order.price);
        if (queue != null) {
            queue.remove(order);
            if (queue.isEmpty()) {
                book.remove(order.price);
            }
        }
    }

    private TreeMap<Long, ArrayDeque<RefOrder>> book(byte side) {
        return side == 0 ? bids : asks;
    }

    public boolean hasOrder(long orderId) {
        return orders.containsKey(orderId);
    }

    public int activeOrderCount() {
        return orders.size();
    }

    public long bestBidPrice() {
        return bids.isEmpty() ? -1L : bids.firstKey();
    }

    public long bestAskPrice() {
        return asks.isEmpty() ? -1L : asks.firstKey();
    }

    public long bestBidQuantity() {
        return levelQuantity(bids);
    }

    public long bestAskQuantity() {
        return levelQuantity(asks);
    }

    private static long levelQuantity(TreeMap<Long, ArrayDeque<RefOrder>> book) {
        if (book.isEmpty()) {
            return 0L;
        }
        long total = 0L;
        for (RefOrder order : book.firstEntry().getValue()) {
            total += order.remaining();
        }
        return total;
    }

    /** Returns {price, totalQuantity, orderCount} per level, best first. */
    public List<long[]> depth(boolean bid, int maxLevels) {
        TreeMap<Long, ArrayDeque<RefOrder>> book = bid ? bids : asks;
        List<long[]> levels = new ArrayList<>();
        for (Map.Entry<Long, ArrayDeque<RefOrder>> entry : book.entrySet()) {
            if (levels.size() >= maxLevels) {
                break;
            }
            long total = 0L;
            for (RefOrder order : entry.getValue()) {
                total += order.remaining();
            }
            levels.add(new long[] {entry.getKey(), total, entry.getValue().size()});
        }
        return levels;
    }

    public List<RefTrade> trades() {
        return trades;
    }

    public int symbolId() {
        return symbolId;
    }
}