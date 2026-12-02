package com.me.matching.service;

import com.me.matching.dto.CancelResult;
import com.me.matching.dto.MatchResult;
import com.me.matching.entity.BookOrder;
import com.me.matching.service.impl.CollectionOrderBook;
import com.me.matching.vo.DepthSnapshot;
import com.me.matching.vo.OrderBookSnapshot;
import com.me.shared.order.OrderCancelEvent;
import com.me.shared.order.OrderPlacedEvent;
import com.me.shared.order.OrderType;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * 撮合引擎入口：按交易对维护独立订单簿。
 *
 * <p>由委托模块在冻结回执流程中<b>进程内同步调用</b>（{@code OrderMatchingService}），
 * 不再消费 {@code me.orders}、也不再直接对接 Kafka。
 *
 * <p><b>锁模型</b>：引擎不再持有全局对象锁，直接以 {@link OrderBook} 实例作为监视器。
 * 同一交易对的 place / cancel / depth / snapshot 串行，不同交易对可并行；订单簿 map
 * 使用 {@link ConcurrentHashMap}，创建订单簿用 {@code computeIfAbsent} 原子完成。
 * 需要全局一致快照时，由快照服务先冻结全部 symbol 批次锁再调用 {@link #snapshot()}。
 *
 * <p>纯 JDK、零 Spring；装配为 Bean 由 {@code com.me.config.MatchingConfig} 负责。
 */
public final class MatchingEngine {

    private final ConcurrentHashMap<String, OrderBook> books = new ConcurrentHashMap<>();

    public MatchResult place(OrderPlacedEvent order) {
        if (order == null || order.symbol() == null || order.symbol().isBlank()) {
            throw new IllegalArgumentException("order and symbol are required");
        }
        OrderBook book = books.computeIfAbsent(order.symbol(), CollectionOrderBook::new);
        synchronized (book) {
            return book.place(order);
        }
    }

    /**
     * 撮合撤单：从对应交易对的订单簿移除挂单。
     *
     * <p>与 {@link #place} 使用同一个 OrderBook 监视器；订单簿不存在或委托不在簿中时返回
     * {@link CancelResult#notFound}，委托模块仍然按委托成交进度解冻剩余冻结资金。
     */
    public CancelResult cancel(OrderCancelEvent cancel) {
        if (cancel == null || cancel.symbol() == null || cancel.symbol().isBlank()) {
            throw new IllegalArgumentException("cancel order and symbol are required");
        }
        if (cancel.orderId() <= 0) {
            throw new IllegalArgumentException(
                    "cancel orderId must be positive: " + cancel.orderId());
        }
        if (cancel.side() == null || cancel.type() == null) {
            throw new IllegalArgumentException("cancel order side and type are required");
        }
        if (cancel.type() == OrderType.LIMIT && cancel.price() <= 0) {
            throw new IllegalArgumentException(
                    "cancel limit order price must be positive: " + cancel.price());
        }
        if (cancel.type() == OrderType.MARKET && cancel.price() != 0) {
            throw new IllegalArgumentException(
                    "cancel market order price must be 0: " + cancel.price());
        }
        OrderBook book = books.get(cancel.symbol());
        if (book == null) {
            return CancelResult.notFound(cancel.orderId(), cancel.symbol());
        }
        BookOrder removed;
        synchronized (book) {
            removed = book.cancel(cancel.orderId(), cancel.side(), cancel.type(),
                    cancel.price());
        }
        if (removed == null) {
            return CancelResult.notFound(cancel.orderId(), cancel.symbol());
        }
        return CancelResult.canceled(cancel.orderId(), cancel.symbol(),
                removed.remainingQuantity());
    }

    /** 返回指定交易对的订单簿；尚未有委托时返回 {@code null}。 */
    public OrderBook book(String symbol) {
        return books.get(symbol);
    }

    /**
     * 返回指定交易对的订单簿深度快照；尚未有委托时返回空快照。
     *
     * @param levels 请求的价位数量，1..100，超出范围由订单簿夹取
     */
    public DepthSnapshot depth(String symbol, int levels) {
        if (symbol == null || symbol.isBlank()) {
            throw new IllegalArgumentException("symbol is required");
        }
        OrderBook book = books.get(symbol);
        if (book == null) {
            return DepthSnapshot.empty(symbol);
        }
        synchronized (book) {
            return book.depth(levels);
        }
    }

    public int symbolCount() {
        return books.size();
    }

    /**
     * 备份快照：按 symbol 升序复制全部订单簿。
     *
     * <p>每本订单簿在自己的监视器内复制；跨 symbol 的一致静止点由调用方保证——
     * 快照服务会先冻结全部 symbol 批次锁再调用本方法。
     */
    public List<OrderBookSnapshot> snapshot() {
        List<OrderBookSnapshot> snapshots = new ArrayList<>(books.size());
        for (OrderBook book : books.values()) {
            synchronized (book) {
                snapshots.add(book.snapshot());
            }
        }
        snapshots.sort(Comparator.comparing(OrderBookSnapshot::symbol));
        return List.copyOf(snapshots);
    }

    /**
     * 快照恢复：用快照内容整体替换全部订单簿。
     *
     * <p>只能在启动恢复阶段、委托 consumer 尚未启动时调用。先在局部结构中构建全部
     * 订单簿，全部成功后再替换，避免异常时留下半恢复状态。
     */
    public void restore(List<OrderBookSnapshot> snapshots) {
        if (snapshots == null) {
            throw new IllegalArgumentException("snapshot books must not be null");
        }
        Map<String, OrderBook> restored = new HashMap<>(snapshots.size() * 2);
        for (OrderBookSnapshot snapshot : snapshots) {
            if (snapshot == null) {
                throw new IllegalArgumentException("snapshot book must not be null");
            }
            if (snapshot.symbol() == null || snapshot.symbol().isBlank()) {
                throw new IllegalArgumentException("snapshot book symbol is missing");
            }
            CollectionOrderBook book = new CollectionOrderBook(snapshot.symbol());
            book.restore(snapshot);
            if (restored.putIfAbsent(snapshot.symbol(), book) != null) {
                throw new IllegalArgumentException(
                        "duplicate snapshot book symbol: " + snapshot.symbol());
            }
        }
        books.clear();
        books.putAll(restored);
    }
}
