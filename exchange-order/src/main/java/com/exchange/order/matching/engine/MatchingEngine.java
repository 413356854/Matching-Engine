package com.exchange.order.matching.engine;

import com.exchange.common.context.OrderLaneContext;
import com.exchange.common.market.OrderStatus;
import com.exchange.common.market.OrderType;
import com.exchange.common.market.Side;
import com.exchange.common.money.Amounts;
import com.exchange.order.matching.index.OrderIndex;
import com.exchange.order.matching.orderbook.OrderBook;
import com.exchange.order.matching.orderbook.PriceLevel;
import com.exchange.order.matching.orderpool.Order;
import com.exchange.order.matching.orderpool.OrderPool;
import com.exchange.wal.WalCorruptionException;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.List;

/**
 * Single-symbol, single-writer matching engine.
 *
 * <p><b>撮合规则（以数量为基准）</b>：</p>
 * <ul>
 *   <li>价格优先、同价时间优先；新单只与对手方限价挂单撮合，成交价为挂单（maker）价格。</li>
 *   <li>每笔成交量 = {@code min(taker 剩余量, maker 剩余量)}（市价买入再受预算约束），
 *       成交金额 = {@code floorAmount(price, quantity, priceScale, baseRawScale, quoteRawScale)}；
 *       金额为 0 的成交不产生。</li>
 *   <li>限价单：价格必须大于 0；买单限价 >= 卖一价 / 卖单限价 <= 买一价才穿越；
 *       未成交剩余量挂入本方价格梯；剩余量已是微尘（金额 floor 为 0）时不挂单。</li>
 *   <li>市价单：价格固定为 0，按 IOC 处理，未成交部分永不挂单；市价买入在预算
 *       （{@code budget > 0}）约束下逐笔折算可买数量，预算耗尽即停止。</li>
 *   <li>挂单剩余量在撮合中（或部分成交后）变成微尘时立即从订单簿移除并回调
 *       {@link TradeSink#onOrderClosed(long)}，由委托侧按终态收尾并退回未使用冻结。</li>
 *   <li>改单保持既有语义：撤下后以新价格/数量重新作为 taker 撮合，剩余挂回。</li>
 * </ul>
 *
 * <p>The engine performs no allocation after construction; see {@link TradeSink} for output.</p>
 */
public final class MatchingEngine {

    public static final byte SUBMIT_ACCEPTED = 0;
    public static final byte SUBMIT_REJECTED_INVALID = 1;
    public static final byte SUBMIT_REJECTED_DUPLICATE = 2;
    public static final byte SUBMIT_REJECTED_CAPACITY = 3;

    public static final byte CANCEL_ACCEPTED = 0;
    public static final byte CANCEL_UNKNOWN_ORDER = 1;

    public static final byte MODIFY_ACCEPTED = 0;
    public static final byte MODIFY_UNKNOWN_ORDER = 1;
    public static final byte MODIFY_INVALID = 2;

    private static final long TRADE_ID_SEQUENCE_MASK = 0x0000FFFFFFFFFFFFL;

    /** 备份用挂单记录（订单簿内按优先级顺序的挂单字段）。 */
    public record OrderState(
            long orderId,
            long userId,
            long price,
            long quantity,
            long filledQuantity,
            byte side,
            long sequence) {
    }

    /** 备份用撮合引擎内存记录：序列计数 + 订单簿挂单记录集（按盘口优先级顺序）。 */
    public record EngineState(
            int symbolId,
            long tradeSequence,
            long orderSequence,
            List<OrderState> orders) {

        public EngineState {
            orders = orders == null ? List.of() : List.copyOf(orders);
        }
    }

    private final int symbolId;
    private final OrderPool pool;
    private final OrderIndex index;
    private final OrderBook book;
    private final TradeSink tradeSink;
    private final int priceScale;
    private final int baseRawScale;
    private final int quoteRawScale;
    private long tradeSequence;
    private long orderSequence;

    public MatchingEngine(int symbolId, int orderCapacity, int levelCapacity, TradeSink tradeSink) {
        this(symbolId, orderCapacity, levelCapacity, tradeSink, 0, 0, 0);
    }

    /**
     * @param priceScale    价格精度 10^-priceScale
     * @param baseRawScale  基础币账本原始精度 10^-baseRawScale
     * @param quoteRawScale 计价币账本原始精度 10^-quoteRawScale
     */
    public MatchingEngine(
            int symbolId,
            int orderCapacity,
            int levelCapacity,
            TradeSink tradeSink,
            int priceScale,
            int baseRawScale,
            int quoteRawScale) {
        if (tradeSink == null) {
            throw new IllegalArgumentException("tradeSink must not be null");
        }
        if (priceScale < 0 || priceScale > 18
                || baseRawScale < 0 || baseRawScale > 18
                || quoteRawScale < 0 || quoteRawScale > 18) {
            throw new IllegalArgumentException("scale out of range");
        }
        this.symbolId = symbolId;
        this.pool = new OrderPool(orderCapacity);
        this.index = new OrderIndex(orderCapacity);
        this.book = new OrderBook(pool, levelCapacity);
        this.tradeSink = tradeSink;
        this.priceScale = priceScale;
        this.baseRawScale = baseRawScale;
        this.quoteRawScale = quoteRawScale;
    }

    /** 兼容入口：限价单（amount 无意义，按 0 处理）。 */
    public byte submitLimit(long orderId, long userId, long price, long quantity, byte side) {
        return submit(orderId, userId, side, OrderType.LIMIT.code(), price, quantity, 0L);
    }

    /**
     * 市价单入口：按 IOC 处理，永不挂单。
     *
     * @param budget 市价买入的计价币预算（最小单位）；卖单传 0
     */
    public byte submitMarket(
            long orderId, long userId, long quantity, byte side, long budget) {
        return submit(orderId, userId, side, OrderType.MARKET.code(), 0L, quantity, budget);
    }

    /**
     * 统一委托入口：限价 / 市价。
     *
     * @param orderType {@link OrderType#LIMIT} 或 {@link OrderType#MARKET}
     * @param amount    市价买入计价币预算；其他订单忽略
     */
    public byte submit(
            long orderId,
            long userId,
            byte side,
            byte orderType,
            long price,
            long quantity,
            long amount) {
        return submit(null, orderId, userId, side, orderType, price, quantity, amount);
    }

    /**
     * 带 Order lane 上下文统一委托入口；上下文沿撮合回调首参透传给 {@link TradeSink}，
     * 接入层据此定位当前 lane 的缓冲对象。
     */
    public byte submit(
            OrderLaneContext context,
            long orderId,
            long userId,
            byte side,
            byte orderType,
            long price,
            long quantity,
            long amount) {
        if (orderId <= 0L || userId <= 0L || quantity <= 0L
                || (side != Side.BUY.code() && side != Side.SELL.code())
                || (orderType != OrderType.LIMIT.code()
                && orderType != OrderType.MARKET.code())) {
            return SUBMIT_REJECTED_INVALID;
        }
        if (orderType == OrderType.LIMIT.code()) {
            if (price <= 0L) {
                return SUBMIT_REJECTED_INVALID;
            }
            try {
                // 同步校验金额换算不溢出，避免进入撮合后整批失败。
                Amounts.floorAmount(price, quantity,
                        priceScale, baseRawScale, quoteRawScale);
            } catch (ArithmeticException e) {
                return SUBMIT_REJECTED_INVALID;
            }
        } else if (price != 0L) {
            return SUBMIT_REJECTED_INVALID;
        }
        Order order = pool.acquire();
        if (order == null) {
            // 池满属于冷路径：保持原有优先级（重复单优先于容量拒绝）。
            return index.contains(orderId)
                    ? SUBMIT_REJECTED_DUPLICATE
                    : SUBMIT_REJECTED_CAPACITY;
        }
        // 一次探测完成重复校验与索引插入；重复单不消耗池槽位与委托序列号。
        if (!index.putIfAbsent(orderId, order.slot)) {
            pool.release(order.slot);
            return SUBMIT_REJECTED_DUPLICATE;
        }
        order.orderId = orderId;
        order.userId = userId;
        order.price = price;
        order.quantity = quantity;
        order.symbolId = symbolId;
        order.side = side;
        order.status = OrderStatus.NEW.code();
        order.sequence = ++orderSequence;

        boolean market = orderType == OrderType.MARKET.code();
        long budget = market && side == Side.BUY.code() ? amount : 0L;
        boolean takerDust = matchTaker(context, order, market, budget);

        long remaining = order.remainingQuantity();
        if (remaining == 0L) {
            order.status = OrderStatus.FILLED.code();
            index.remove(orderId);
            pool.release(order.slot);
        } else if (market || takerDust || isDust(order.price, remaining)) {
            // 市价单 IOC、或 taker 剩余已是微尘：不挂单，委托侧按终态收尾并退回冻结。
            order.status = OrderStatus.CANCELED.code();
            index.remove(orderId);
            pool.release(order.slot);
        } else if (!book.addOrder(order)) {
            index.remove(orderId);
            pool.release(order.slot);
            throw new IllegalStateException("order book level capacity exhausted");
        } else {
            updateRestingStatus(order);
        }
        return SUBMIT_ACCEPTED;
    }

    public byte cancel(long orderId) {
        Order order = orderOf(orderId);
        if (order == null) {
            return CANCEL_UNKNOWN_ORDER;
        }
        book.removeOrder(order);
        order.status = OrderStatus.CANCELED.code();
        index.remove(orderId);
        pool.release(order.slot);
        return CANCEL_ACCEPTED;
    }

    public byte modify(long orderId, long newPrice, long newQuantity) {
        Order order = orderOf(orderId);
        if (order == null) {
            return MODIFY_UNKNOWN_ORDER;
        }
        if (newPrice <= 0L || newQuantity <= 0L || newQuantity <= order.filledQuantity) {
            return MODIFY_INVALID;
        }
        if (newPrice == order.price && newQuantity == order.quantity) {
            return MODIFY_ACCEPTED;
        }
        book.removeOrder(order);
        order.price = newPrice;
        order.quantity = newQuantity;
        boolean takerDust = matchTaker(null, order, false, 0L);
        long remaining = order.remainingQuantity();
        if (remaining == 0L) {
            order.status = OrderStatus.FILLED.code();
            index.remove(orderId);
            pool.release(order.slot);
        } else if (takerDust || isDust(order.price, remaining)) {
            order.status = OrderStatus.CANCELED.code();
            index.remove(orderId);
            pool.release(order.slot);
        } else if (!book.addOrder(order)) {
            index.remove(orderId);
            pool.release(order.slot);
            throw new IllegalStateException("order book level capacity exhausted");
        } else {
            updateRestingStatus(order);
        }
        return MODIFY_ACCEPTED;
    }

    /**
     * 与对手方限价单撮合（数量基准 + 微尘处理）。
     *
     * @return taker 剩余量在该价位因金额 floor 为 0 被判定为微尘时为 true
     */
    private boolean matchTaker(
            OrderLaneContext context, Order taker, boolean market, long budget) {
        boolean bid = taker.side == Side.BUY.code();
        boolean budgetActive = market && bid && budget > 0L;
        long budgetRemaining = budget;
        boolean budgetExhausted = false;
        boolean takerDust = false;
        while (taker.remainingQuantity() > 0L && !budgetExhausted) {
            PriceLevel level = bid ? book.bestAskLevel() : book.bestBidLevel();
            if (level == null) {
                break;
            }
            if (!market) {
                if (bid) {
                    if (taker.price < level.price) {
                        break;
                    }
                } else if (taker.price > level.price) {
                    break;
                }
            }
            int makerSlot = level.headOrderSlot;
            if (makerSlot < 0) {
                break;
            }
            Order maker = pool.get(makerSlot);
            long makerPrice = maker.price;

            // 挂单剩余在当前价位永远算不出非零金额：关闭并通知委托侧收尾退款。
            if (isDust(makerPrice, maker.remainingQuantity())) {
                closeDustOrder(context, maker);
                continue;
            }

            long fillQuantity = Math.min(taker.remainingQuantity(), maker.remainingQuantity());
            if (budgetActive) {
                long affordable = Amounts.maxQuantityForBudget(
                        budgetRemaining, makerPrice,
                        priceScale, baseRawScale, quoteRawScale);
                if (affordable <= 0L) {
                    budgetExhausted = true;
                    break;
                }
                if (affordable < fillQuantity) {
                    fillQuantity = affordable;
                    budgetExhausted = true;
                }
            }

            long amount = amountAt(makerPrice, fillQuantity);
            if (amount <= 0L) {
                // taker 剩余在该价位已算不出非零金额：按微尘停止撮合，剩余不挂单。
                takerDust = true;
                break;
            }

            long tradePrice = makerPrice;
            long tradeId = nextTradeId();
            taker.filledQuantity += fillQuantity;
            book.fillOrder(maker, fillQuantity);
            tradeSink.onTrade(
                    context, tradeId, symbolId, tradePrice, fillQuantity,
                    taker.orderId, maker.orderId, taker.side);
            if (budgetActive) {
                budgetRemaining -= amount;
            }

            if (maker.isFilled()) {
                maker.status = OrderStatus.FILLED.code();
                index.remove(maker.orderId);
                pool.release(maker.slot);
            } else {
                maker.status = OrderStatus.PARTIALLY_FILLED.code();
                if (isDust(makerPrice, maker.remainingQuantity())) {
                    // 部分成交后剩余变成微尘：立即关闭，不留在簿中等待下一次撮合。
                    closeDustOrder(context, maker);
                }
            }
        }
        return takerDust;
    }

    /** 从订单簿移除微尘挂单并回调委托侧收尾。 */
    private void closeDustOrder(OrderLaneContext context, Order maker) {
        long closedOrderId = maker.orderId;
        book.removeOrder(maker);
        maker.status = OrderStatus.CANCELED.code();
        index.remove(closedOrderId);
        pool.release(maker.slot);
        tradeSink.onOrderClosed(context, closedOrderId);
    }

    private long amountAt(long price, long quantity) {
        return Amounts.floorAmount(
                price, quantity, priceScale, baseRawScale, quoteRawScale);
    }

    /** 该数量在给定价格下的成交金额 floor 为 0，视为不可交易的微尘。 */
    private boolean isDust(long price, long quantity) {
        return amountAt(price, quantity) <= 0L;
    }

    private void updateRestingStatus(Order order) {
        if (order.filledQuantity == 0L) {
            order.status = OrderStatus.NEW.code();
        } else {
            order.status = OrderStatus.PARTIALLY_FILLED.code();
        }
    }

    private long nextTradeId() {
        tradeSequence++;
        return ((long) (symbolId & 0xFFFF) << 48) | (tradeSequence & TRADE_ID_SEQUENCE_MASK);
    }

    private Order orderOf(long orderId) {
        int slot = index.get(orderId);
        return slot < 0 ? null : pool.get(slot);
    }

    /** 委托当前是否仍挂在订单簿中（市价单、微尘剩余、已完全成交均为 false）。 */
    public boolean isResting(long orderId) {
        return index.contains(orderId);
    }

    public int symbolId() {
        return symbolId;
    }

    /** 盘口变更版本号：OrderBook 每次入档 / 出档 / 撮合减量递增。 */
    public long bookVersion() {
        return book.version();
    }

    public int activeOrderCount() {
        return index.size();
    }

    public long tradeCount() {
        return tradeSequence;
    }

    public long bestBidPrice() {
        return book.bestBidPrice();
    }

    public long bestAskPrice() {
        return book.bestAskPrice();
    }

    public long bestBidQuantity() {
        return book.bestBidQuantity();
    }

    public long bestAskQuantity() {
        return book.bestAskQuantity();
    }

    public int bidLevelCount() {
        return book.bidLevelCount();
    }

    public int askLevelCount() {
        return book.askLevelCount();
    }

    public long bidPriceAt(int index) {
        return book.bidPriceAt(index);
    }

    public long bidQuantityAt(int index) {
        return book.bidQuantityAt(index);
    }

    public int bidOrderCountAt(int index) {
        return book.bidOrderCountAt(index);
    }

    public long askPriceAt(int index) {
        return book.askPriceAt(index);
    }

    public long askQuantityAt(int index) {
        return book.askQuantityAt(index);
    }

    public int askOrderCountAt(int index) {
        return book.askOrderCountAt(index);
    }

    /** Serializes active orders (book priority order) plus sequence counters for recovery. */
    public byte[] snapshotPayload() {
        try {
            ByteArrayOutputStream bytes = new ByteArrayOutputStream();
            try (DataOutputStream out = new DataOutputStream(bytes)) {
                out.writeInt(1); // snapshot version
                out.writeInt(symbolId);
                out.writeInt(pool.capacity());
                out.writeInt(book.levelCapacity());
                out.writeLong(tradeSequence);
                out.writeLong(orderSequence);
                out.writeInt(index.size());
                book.forEachOrder(order -> {
                    try {
                        out.writeLong(order.orderId);
                        out.writeLong(order.userId);
                        out.writeLong(order.price);
                        out.writeLong(order.quantity);
                        out.writeLong(order.filledQuantity);
                        out.writeByte(order.side);
                        out.writeLong(order.sequence);
                    } catch (IOException e) {
                        throw new UncheckedIOException(e);
                    }
                });
            }
            return bytes.toByteArray();
        } catch (IOException e) {
            throw new UncheckedIOException("failed to serialize matching snapshot", e);
        }
    }

    /**
     * 导出备份模式内存记录：序列计数 + 订单簿挂单记录集（买盘/卖盘按优先级顺序，同价 FIFO）。
     */
    public EngineState exportState() {
        List<OrderState> resting = new ArrayList<>(index.size());
        book.forEachOrder(order -> resting.add(new OrderState(
                order.orderId,
                order.userId,
                order.price,
                order.quantity,
                order.filledQuantity,
                order.side,
                order.sequence)));
        return new EngineState(symbolId, tradeSequence, orderSequence, resting);
    }

    /**
     * 从备份模式内存记录重建撮合引擎（容量/精度取当前配置）。
     */
    public static MatchingEngine fromState(
            EngineState state,
            int orderCapacity,
            int levelCapacity,
            TradeSink tradeSink,
            int priceScale,
            int baseRawScale,
            int quoteRawScale) {
        if (state == null) {
            throw new WalCorruptionException("matching backup state must not be null");
        }
        if (state.symbolId() < 0 || state.tradeSequence() < 0L || state.orderSequence() < 0L) {
            throw new WalCorruptionException("invalid matching backup state header: symbolId="
                    + state.symbolId() + " tradeSequence=" + state.tradeSequence()
                    + " orderSequence=" + state.orderSequence());
        }
        MatchingEngine engine = new MatchingEngine(
                state.symbolId(), orderCapacity, levelCapacity, tradeSink,
                priceScale, baseRawScale, quoteRawScale);
        engine.tradeSequence = state.tradeSequence();
        engine.orderSequence = state.orderSequence();
        for (OrderState item : state.orders()) {
            if (item == null
                    || item.orderId() <= 0L
                    || item.userId() <= 0L
                    || item.price() <= 0L
                    || item.quantity() <= 0L
                    || item.filledQuantity() < 0L
                    || item.filledQuantity() >= item.quantity()
                    || (item.side() != Side.BUY.code() && item.side() != Side.SELL.code())) {
                throw new WalCorruptionException(
                        "invalid resting order in matching backup state: orderId="
                                + (item == null ? "null" : item.orderId()));
            }
            Order order = engine.pool.acquire();
            if (order == null) {
                throw new WalCorruptionException("matching backup state exceeds order capacity");
            }
            order.orderId = item.orderId();
            order.userId = item.userId();
            order.price = item.price();
            order.quantity = item.quantity();
            order.filledQuantity = item.filledQuantity();
            order.symbolId = state.symbolId();
            order.side = item.side();
            order.status = item.filledQuantity() > 0L
                    ? OrderStatus.PARTIALLY_FILLED.code()
                    : OrderStatus.NEW.code();
            order.sequence = item.sequence();
            if (!engine.index.put(order.orderId, order.slot)) {
                throw new WalCorruptionException(
                        "duplicate order in matching backup state: " + item.orderId());
            }
            if (!engine.book.addOrder(order)) {
                throw new WalCorruptionException("matching backup state exceeds level capacity");
            }
        }
        return engine;
    }

    /** Rebuilds a matching engine from a snapshot produced by {@link #snapshotPayload()}. */
    public static MatchingEngine fromSnapshot(byte[] payload, TradeSink tradeSink) {
        try (DataInputStream in = new DataInputStream(new ByteArrayInputStream(payload))) {
            int version = in.readInt();
            if (version != 1) {
                throw new WalCorruptionException("unsupported matching snapshot version: " + version);
            }
            int snapshotSymbolId = in.readInt();
            int orderCapacity = in.readInt();
            int levelCapacity = in.readInt();
            long tradeSequence = in.readLong();
            long orderSequence = in.readLong();
            int activeOrders = in.readInt();
            if (orderCapacity <= 0 || levelCapacity <= 0
                    || activeOrders < 0 || activeOrders > orderCapacity) {
                throw new WalCorruptionException("invalid matching snapshot header");
            }
            MatchingEngine engine =
                    new MatchingEngine(snapshotSymbolId, orderCapacity, levelCapacity, tradeSink);
            engine.tradeSequence = tradeSequence;
            engine.orderSequence = orderSequence;
            for (int i = 0; i < activeOrders; i++) {
                long orderId = in.readLong();
                long userId = in.readLong();
                long price = in.readLong();
                long quantity = in.readLong();
                long filledQuantity = in.readLong();
                byte side = in.readByte();
                long sequence = in.readLong();
                Order order = engine.pool.acquire();
                if (order == null) {
                    throw new WalCorruptionException("matching snapshot exceeds order capacity");
                }
                order.orderId = orderId;
                order.userId = userId;
                order.price = price;
                order.quantity = quantity;
                order.filledQuantity = filledQuantity;
                order.symbolId = snapshotSymbolId;
                order.side = side;
                order.status = filledQuantity > 0L
                        ? OrderStatus.PARTIALLY_FILLED.code()
                        : OrderStatus.NEW.code();
                order.sequence = sequence;
                if (!engine.index.put(orderId, order.slot)) {
                    throw new WalCorruptionException("duplicate order in matching snapshot: " + orderId);
                }
                if (!engine.book.addOrder(order)) {
                    throw new WalCorruptionException("matching snapshot exceeds level capacity");
                }
            }
            return engine;
        } catch (IOException e) {
            throw new WalCorruptionException("corrupt matching snapshot", e);
        }
    }
}
