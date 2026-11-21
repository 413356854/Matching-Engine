package com.me.matching.service.impl;

import com.me.matching.dto.MatchResult;
import com.me.matching.entity.BookOrder;
import com.me.matching.entity.Trade;
import com.me.matching.service.OrderBook;
import com.me.matching.vo.BookOrderSnapshot;
import com.me.matching.vo.DepthLevel;
import com.me.matching.vo.DepthSnapshot;
import com.me.matching.vo.OrderBookSnapshot;
import com.me.matching.vo.PriceLevelSnapshot;
import com.me.shared.money.Amounts;
import com.me.shared.order.OrderPlacedEvent;
import com.me.shared.order.OrderSide;
import com.me.shared.order.OrderType;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.NavigableMap;
import java.util.Set;
import java.util.TreeMap;

/**
 * M0 集合版订单簿：{@code TreeMap} 价格梯 + {@code LinkedHashMap} FIFO。
 *
 * <h2>数据结构</h2>
 * <ul>
 *   <li><b>限价单</b>：{@code TreeMap<price, LinkedHashMap<orderId, BookOrder>>}。
 *       买盘价格降序、卖盘价格升序，TreeMap 提供价格优先；同一价位的 LinkedHashMap
 *       按插入顺序提供时间优先（FIFO）。</li>
 *   <li><b>市价单</b>：不挂单。市价单按 <b>IOC</b>（Immediate-Or-Cancel）处理：只在
 *       到达当次与对手方限价单撮合，未成交部分立即撤销，由委托模块解冻剩余资金。</li>
 * </ul>
 *
 * <h2>撮合规则</h2>
 * <ol>
 *   <li>新委托<b>只与对手方限价单撮合</b>：买吃卖盘最低价、卖吃买盘最高价；
 *       限价单价格不穿越时停止，市价单一路吃到没有可成交的限价单。</li>
 *   <li><b>金额按数量基准向下取整</b>：{@code amount = floor(price × quantity / 10^baseRawScale)}。
 *       金额为 0 的成交不产生：剩余数量在当前价格永远算不出非零金额的挂单会被移除
 *       （{@link MatchResult#closedOrderIds()}），由委托模块按终态收尾并退回未使用冻结。</li>
 *   <li><b>限价单</b>撮合后的剩余量挂入本方价格梯；taker 剩余若是粉尘则不挂单
 *       （{@link MatchResult#remainingRested()} = false），由委托模块收尾。</li>
 *   <li><b>金额驱动的市价买入</b>：{@code frozenAmount > 0} 时，每笔成交量还受剩余
 *       预算约束，预算耗尽即停止；剩余预算由委托模块退回。</li>
 *   <li>每笔成交<b>以数量为基准</b>：成交量 = min(新单剩余量, 挂单剩余量)；
 *       金额 = floor(成交量 × 成交价 / 10^baseRawScale)。</li>
 * </ol>
 *
 * <h2>成交价</h2>
 * <ul>
 *   <li>限价 vs 限价：取挂单（maker）价格，价格优先、时间优先。</li>
 *   <li>市价 vs 限价：取限价单（maker）价格。</li>
 * </ul>
 *
 * <p><b>调用约定</b>：撮合引擎不保存已处理 orderId 的去重集合。委托模块保证同一 orderId
 * 只在 {@code ACCEPTED → PAID} 的状态推进中产生一次 {@link OrderPlacedEvent}；重复冻结回执
 * 由委托状态机忽略，不会再次进入本方法。
 *
 * <p><b>线程模型</b>：撮合写入由委托模块在冻结回执监听线程中同步驱动（当前
 * {@code concurrency=1}，单线程顺序调用）；REST 深度查询会并发读取价格梯。M0 用同一个监视器锁
 * 保护 {@link #place} 和 {@link #depth}，保证快照一致性；读查询低频，锁开销可忽略。
 * 若将来提高消费并发，需要按 symbol 串行化后才能保持价格-时间优先。
 */
public final class CollectionOrderBook implements OrderBook {

    /** 单次深度查询最多返回的价位数量。 */
    public static final int MAX_DEPTH_LEVELS = 100;

    private final String symbol;

    /** 限价买盘：价格降序，最高买价在 firstKey()。 */
    private final NavigableMap<Long, LinkedHashMap<Long, BookOrder>> limitBids =
            new TreeMap<>(Comparator.reverseOrder());

    /** 限价卖盘：价格升序，最低卖价在 firstKey()。 */
    private final NavigableMap<Long, LinkedHashMap<Long, BookOrder>> limitAsks = new TreeMap<>();

    private long nextTradeId = 1L;

    public CollectionOrderBook(String symbol) {
        if (symbol == null || symbol.isBlank()) {
            throw new IllegalArgumentException("symbol is required");
        }
        this.symbol = symbol;
    }

    @Override
    public String symbol() {
        return symbol;
    }

    @Override
    public synchronized MatchResult place(OrderPlacedEvent order) {
        validate(order);

        boolean buy = order.side() == OrderSide.BUY;
        // 市价买入是金额驱动的即时单：frozenAmount 是计价币预算，撮合时按卖价折算可买数量，
        // 预算耗尽或没有可成交价位即结束，剩余数量不挂单（未用完的预算由委托模块退回）。
        MatchBudget budget = buy && order.type() == OrderType.MARKET && order.frozenAmount() > 0
                ? new MatchBudget(order.frozenAmount())
                : null;
        long remaining = order.quantity();
        List<Trade> trades = new ArrayList<>();
        List<Long> closedOrderIds = new ArrayList<>();

        // 1) 与对手方限价单撮合：价格优先 + 同价 FIFO。
        MatchOutcome outcome = matchLimitOrders(buy ? limitAsks : limitBids, order, remaining,
                trades, budget, closedOrderIds);
        remaining = outcome.remaining();

        // 2) 市价单按 IOC 处理：未成交部分立即撤销，不进入订单簿，由委托模块解冻剩余资金；
        //    限价单剩余量挂入本方价格梯，但以下两种情况视为粉尘、不挂单：
        //    - 撮合过程中出现过金额为 0 的成交（taker 剩余本身就是粉尘）；
        //    - 剩余量在本方限价下也永远算不出非零金额。
        boolean dustRemainder = outcome.takerDust()
                || (remaining > 0 && order.type() == OrderType.LIMIT
                && isDust(order.price(), remaining, order));
        boolean rested = false;
        if (remaining > 0 && order.type() == OrderType.LIMIT && !dustRemainder) {
            rest(order, remaining);
            rested = true;
        }
        return MatchResult.matched(order.orderId(), order.quantity(), remaining, trades,
                closedOrderIds, rested);
    }

    /**
     * 从订单簿移除挂单：限价单按方向 + 价格直接定位价格档位，再按 orderId 移除。
     * 价格档位被撤空时同步删除该档位，避免深度快照出现 0 数量的空档。
     *
     * <p>市价单按 IOC 处理，只在一次撮合调用内存在，永远不会出现在订单簿中，
     * 因此对市价单的撤单返回 {@code null}（未找到）。
     */
    @Override
    public synchronized BookOrder cancel(long orderId, OrderSide side, OrderType type,
                                         long price) {
        if (type == OrderType.MARKET) {
            return null;
        }
        NavigableMap<Long, LinkedHashMap<Long, BookOrder>> book = limitBook(side);
        LinkedHashMap<Long, BookOrder> level = book.get(price);
        if (level == null) {
            return null;
        }
        BookOrder removed = level.remove(orderId);
        if (removed != null && level.isEmpty()) {
            book.remove(price);
        }
        return removed;
    }

    /**
     * 与对手方限价价格梯撮合。买盘吃卖盘（价格从低到高），卖盘吃买盘（价格从高到低）；
     * 新委托是限价单时只吃到自己的限价为止，市价单则一路吃到没有可成交的限价单。
     */
    private MatchOutcome matchLimitOrders(
                                  NavigableMap<Long, LinkedHashMap<Long, BookOrder>> opposite,
                                  OrderPlacedEvent taker,
                                  long remaining,
                                  List<Trade> trades,
                                  MatchBudget budget,
                                  List<Long> closedOrderIds) {
        Iterator<Map.Entry<Long, LinkedHashMap<Long, BookOrder>>> levels =
                opposite.entrySet().iterator();
        while (remaining > 0 && levels.hasNext()) {
            if (budget != null && budget.exhausted) {
                break;
            }
            Map.Entry<Long, LinkedHashMap<Long, BookOrder>> level = levels.next();
            long makerPrice = level.getKey();
            if (!crosses(taker, makerPrice)) {
                break;
            }

            LinkedHashMap<Long, BookOrder> makers = level.getValue();
            Iterator<BookOrder> makerIt = makers.values().iterator();
            while (remaining > 0 && makerIt.hasNext()) {
                if (budget != null && budget.exhausted) {
                    break;
                }
                BookOrder maker = makerIt.next();

                // 挂单剩余在当前价位永远算不出非零金额：从簿中关闭，由委托模块收尾退款。
                if (isDust(makerPrice, maker.remainingQuantity(), taker)) {
                    makerIt.remove();
                    closedOrderIds.add(maker.orderId());
                    continue;
                }

                long fillQuantity = Math.min(remaining, maker.remainingQuantity());
                if (budget != null) {
                    long affordable = Amounts.maxQuantityForBudget(budget.remaining, makerPrice,
                            taker.priceScale(), taker.baseRawScale(), taker.quoteRawScale());
                    if (affordable <= 0) {
                        budget.exhausted = true;
                        break;
                    }
                    if (affordable < fillQuantity) {
                        fillQuantity = affordable;
                        budget.exhausted = true;
                    }
                }

                long amount = amountAt(taker, makerPrice, fillQuantity);
                if (amount <= 0) {
                    // taker 剩余在该价位已算不出非零金额（挂单剩余本身可算出非零金额）。
                    // 按粉尘处理：停止撮合，taker 剩余不挂单，由委托模块收尾并退回冻结。
                    return new MatchOutcome(remaining, true);
                }

                Trade trade = Trade.matched(
                        nextTradeId++,
                        symbol,
                        taker.orderId(),
                        maker.orderId(),
                        taker.userId(),
                        maker.userId(),
                        taker.side(),
                        makerPrice,
                        fillQuantity,
                        taker.priceScale(),
                        taker.baseRawScale(),
                        taker.quoteRawScale());
                if (budget != null) {
                    budget.remaining -= amount;
                }
                maker.reduce(fillQuantity);
                trades.add(trade);
                remaining -= fillQuantity;

                if (maker.filled()) {
                    makerIt.remove();
                } else if (isDust(makerPrice, maker.remainingQuantity(), taker)) {
                    // 部分成交后剩余变成粉尘：立即关闭，不留在簿中等待下一次撮合。
                    makerIt.remove();
                    closedOrderIds.add(maker.orderId());
                }
            }
            if (makers.isEmpty()) {
                levels.remove();
            }
        }
        return new MatchOutcome(remaining, false);
    }

    /** 撮合结果：剩余量 + taker 剩余是否因金额为 0 被判定为粉尘。 */
    private record MatchOutcome(long remaining, boolean takerDust) {
    }

    private static long amountAt(OrderPlacedEvent order, long price, long quantity) {
        return Amounts.floorAmount(price, quantity,
                order.priceScale(), order.baseRawScale(), order.quoteRawScale());
    }

    /** 该数量在给定价格下的成交金额 floor 为 0，视为不可交易的粉尘。 */
    private static boolean isDust(long price, long quantity, OrderPlacedEvent order) {
        return amountAt(order, price, quantity) == 0;
    }

    /** 金额驱动市价买入的剩余预算；{@code exhausted} 表示预算已买不起下一单位。 */
    private static final class MatchBudget {

        private long remaining;
        private boolean exhausted;

        private MatchBudget(long remaining) {
            this.remaining = remaining;
        }
    }

    /**
     * 新单是限价单时判断能否与 makerPrice 成交；市价单无价格约束。
     */
    private boolean crosses(OrderPlacedEvent taker, long makerPrice) {
        if (taker.type() == OrderType.MARKET) {
            return true;
        }
        return taker.side() == OrderSide.BUY
                ? makerPrice <= taker.price()
                : makerPrice >= taker.price();
    }

    /**
     * 剩余量挂入限价簿：price -> LinkedHashMap。市价单按 IOC 处理，不会走到这里。
     */
    private void rest(OrderPlacedEvent order, long remaining) {
        if (order.type() != OrderType.LIMIT) {
            throw new IllegalArgumentException(
                    "market order must not rest: orderId=" + order.orderId());
        }
        BookOrder bookOrder = new BookOrder(order, remaining);
        limitBook(order.side())
                .computeIfAbsent(order.price(), price -> new LinkedHashMap<>())
                .put(order.orderId(), bookOrder);
    }

    private NavigableMap<Long, LinkedHashMap<Long, BookOrder>> limitBook(OrderSide side) {
        return side == OrderSide.BUY ? limitBids : limitAsks;
    }

    @Override
    public int limitOrderCount(OrderSide side) {
        int count = 0;
        for (LinkedHashMap<Long, BookOrder> level : limitBook(side).values()) {
            count += level.size();
        }
        return count;
    }

    @Override
    public BookOrder find(long orderId) {
        for (LinkedHashMap<Long, BookOrder> level : limitBids.values()) {
            BookOrder order = level.get(orderId);
            if (order != null) {
                return order;
            }
        }
        for (LinkedHashMap<Long, BookOrder> level : limitAsks.values()) {
            BookOrder order = level.get(orderId);
            if (order != null) {
                return order;
            }
        }
        return null;
    }

    @Override
    public synchronized OrderBookSnapshot snapshot() {
        return new OrderBookSnapshot(
                symbol,
                snapshotLevels(limitBids),
                snapshotLevels(limitAsks),
                nextTradeId);
    }

    /**
     * 从快照重建订单簿；只允许启动恢复阶段使用。
     *
     * <p>先在局部结构中构建并校验，全部成功后再替换当前状态，避免异常时留下半更新订单簿。
     */
    public synchronized void restore(OrderBookSnapshot snapshot) {
        if (snapshot == null) {
            throw new IllegalArgumentException("snapshot book must not be null");
        }
        if (!symbol.equals(snapshot.symbol())) {
            throw new IllegalArgumentException("snapshot book symbol " + snapshot.symbol()
                    + " does not match " + symbol);
        }
        if (snapshot.bids() == null || snapshot.asks() == null) {
            throw new IllegalArgumentException("snapshot book is incomplete: " + symbol);
        }
        if (snapshot.nextTradeId() < 1) {
            throw new IllegalArgumentException("snapshot book nextTradeId must be positive: "
                    + symbol + ", nextTradeId=" + snapshot.nextTradeId());
        }

        NavigableMap<Long, LinkedHashMap<Long, BookOrder>> restoredBids =
                new TreeMap<>(Comparator.reverseOrder());
        NavigableMap<Long, LinkedHashMap<Long, BookOrder>> restoredAsks = new TreeMap<>();
        Set<Long> allOrderIds = new HashSet<>();

        restoreLevels(snapshot.bids(), OrderSide.BUY, restoredBids, allOrderIds);
        restoreLevels(snapshot.asks(), OrderSide.SELL, restoredAsks, allOrderIds);

        limitBids.clear();
        limitBids.putAll(restoredBids);
        limitAsks.clear();
        limitAsks.putAll(restoredAsks);
        nextTradeId = snapshot.nextTradeId();
    }

    private void restoreLevels(List<PriceLevelSnapshot> levels,
                               OrderSide expectedSide,
                               NavigableMap<Long, LinkedHashMap<Long, BookOrder>> target,
                               Set<Long> allOrderIds) {
        for (PriceLevelSnapshot level : levels) {
            if (level == null || level.orders() == null || level.orders().isEmpty()) {
                throw new IllegalArgumentException("snapshot book has empty price level");
            }
            if (level.price() <= 0) {
                throw new IllegalArgumentException("snapshot price level must be positive: "
                        + level.price());
            }
            LinkedHashMap<Long, BookOrder> orders = new LinkedHashMap<>(level.orders().size() * 2);
            for (BookOrderSnapshot order : level.orders()) {
                if (order == null || order.type() != OrderType.LIMIT
                        || order.side() != expectedSide
                        || order.price() != level.price()) {
                    throw new IllegalArgumentException("snapshot limit order does not match "
                            + "price level: " + order);
                }
                BookOrder restored = BookOrder.fromSnapshot(order);
                if (!symbol.equals(restored.symbol())) {
                    throw new IllegalArgumentException("snapshot book order symbol mismatch: "
                            + restored.symbol() + " != " + symbol);
                }
                if (!allOrderIds.add(restored.orderId())) {
                    throw new IllegalArgumentException("duplicate snapshot book orderId: "
                            + restored.orderId());
                }
                orders.put(restored.orderId(), restored);
            }
            if (target.put(level.price(), orders) != null) {
                throw new IllegalArgumentException("duplicate snapshot price level: "
                        + level.price());
            }
        }
    }

    private static List<PriceLevelSnapshot> snapshotLevels(
            NavigableMap<Long, LinkedHashMap<Long, BookOrder>> book) {
        List<PriceLevelSnapshot> levels = new ArrayList<>(book.size());
        for (Map.Entry<Long, LinkedHashMap<Long, BookOrder>> entry : book.entrySet()) {
            List<BookOrderSnapshot> orders = new ArrayList<>(entry.getValue().size());
            for (BookOrder order : entry.getValue().values()) {
                orders.add(order.toSnapshot());
            }
            levels.add(new PriceLevelSnapshot(entry.getKey(), List.copyOf(orders)));
        }
        return List.copyOf(levels);
    }

    @Override
    public synchronized DepthSnapshot depth(int levels) {
        int maxLevels = Math.max(1, Math.min(levels, MAX_DEPTH_LEVELS));
        List<DepthLevel> bids = aggregateLevels(limitBids, maxLevels);
        List<DepthLevel> asks = aggregateLevels(limitAsks, maxLevels);
        return new DepthSnapshot(
                symbol,
                bids,
                asks,
                bids.isEmpty() ? null : bids.get(0).price(),
                asks.isEmpty() ? null : asks.get(0).price(),
                Instant.now());
    }

    /**
     * 按价格档位聚合剩余数量。买盘 TreeMap 是价格降序、卖盘是价格升序，
     * 因此返回列表首项就是买一 / 卖一。
     */
    private static List<DepthLevel> aggregateLevels(
            NavigableMap<Long, LinkedHashMap<Long, BookOrder>> book, int maxLevels) {
        List<DepthLevel> levels = new ArrayList<>(Math.min(maxLevels, book.size()));
        for (Map.Entry<Long, LinkedHashMap<Long, BookOrder>> entry : book.entrySet()) {
            if (levels.size() >= maxLevels) {
                break;
            }
            long quantity = 0;
            for (BookOrder order : entry.getValue().values()) {
                quantity += order.remainingQuantity();
            }
            levels.add(new DepthLevel(entry.getKey(), quantity, entry.getValue().size()));
        }
        return levels;
    }

    private void validate(OrderPlacedEvent order) {
        if (order == null) {
            throw new IllegalArgumentException("order must not be null");
        }
        if (!symbol.equals(order.symbol())) {
            throw new IllegalArgumentException(
                    "order symbol " + order.symbol() + " does not belong to book " + symbol);
        }
        if (order.orderId() <= 0) {
            throw new IllegalArgumentException("orderId must be positive: " + order.orderId());
        }
        if (order.userId() <= 0) {
            throw new IllegalArgumentException("userId must be positive: " + order.userId());
        }
        if (order.side() == null) {
            throw new IllegalArgumentException("order side is required");
        }
        if (order.type() == null) {
            throw new IllegalArgumentException("order type is required");
        }
        if (order.quantity() <= 0) {
            throw new IllegalArgumentException("quantity must be positive: " + order.quantity());
        }
        if (order.type() == OrderType.LIMIT && order.price() <= 0) {
            throw new IllegalArgumentException(
                    "limit order price must be positive: " + order.price());
        }
        if (order.type() == OrderType.MARKET && order.price() != 0) {
            throw new IllegalArgumentException("market order price must be 0: " + order.price());
        }
    }
}
