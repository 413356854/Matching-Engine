package com.exchange.order.entrust.impl;

import com.exchange.common.api.OrderQueryResult;
import com.exchange.common.api.OrderRequest;
import com.exchange.common.api.OrderResult;
import com.exchange.common.api.OrderSummary;
import com.exchange.common.context.OrderLaneContext;
import com.exchange.common.history.HistorySink;
import com.exchange.common.market.OrderBookSnapshot;
import com.exchange.common.market.OrderStatus;
import com.exchange.common.market.OrderType;
import com.exchange.common.market.RejectReason;
import com.exchange.common.market.Side;
import com.exchange.common.metrics.CoreMetrics;
import com.exchange.common.money.Amounts;
import com.exchange.common.notify.OrderNotificationRecord;
import com.exchange.common.time.HighResClock;
import com.exchange.order.entrust.AsyncAccountPort;
import com.exchange.order.entrust.OrderHistorySink;
import com.exchange.order.entrust.OrderNotificationSink;
import com.exchange.order.entrust.OrderService;
import com.exchange.order.entrust.TradeHistorySink;
import com.exchange.common.entity.OrderRecord;
import com.exchange.order.backup.OrderBackupState;
import com.exchange.order.matching.engine.MatchingEngine;
import com.exchange.order.matching.engine.TradeSink;
import com.exchange.wal.WalCorruptionException;
import java.lang.System.Logger;
import java.lang.System.Logger.Level;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReferenceArray;
import java.util.function.Function;

/**
 * Order Slot 的委托核心：校验、撮合、结算编排。
 *
 * <p>Order 模块不保存结果表，也不做 orderId 重复判断：重复请求由外部接入模块（如接口请求模块）
 * 拦截，进入 Order 的一定是新委托。</p>
 *
 * <p>下单链路完全异步：收到委托先以 {@code FREEZE_PENDING} 状态直接放入 {@link #orders}，
 * 把冻结请求投递到账户所属 Account Slot 队列后立即返回；Account 的 {@code FREEZE_ACK} 回到
 * 本 Order Slot 队列后（{@link #onFreezeAck}）才进入撮合、生成结算账单并通过委托通知出口
 * 推送状态变更。冻结成功把订单状态改为 {@code NEW}；冻结失败的订单标记为 {@code REJECTED}
 * 并从 {@link #orders} 删除。</p>
 *
 * <p>线程约束：每条 Order Slot 使用固定的 insert/update 两条执行线程。
 * {@link #submitAsync} 只由 insert 线程调用：不做订单重复检查，每一笔 newOrder 都作为
 * 新委托写入 {@link #orders}（FREEZE_PENDING）并投递冻结命令，冻结成功即进入撮合；
 * {@link #onFreezeAck} 与 {@link #cancelAsync} 只由 update 线程调用，独占已创建委托
 * 的状态、{@link MatchingEngine} 及撮合。两条线程通过并发表 {@link #orders}
 * 共享数据，无共享锁。冻结/解冻、结算和历史回调可能从
 * insert/update 两条线程并发进入，调用方的出口实现必须线程安全或按调用线程隔离。</p>
 */
public final class OrderServiceImpl implements OrderService, TradeSink {

    private static final Logger LOG = System.getLogger(OrderServiceImpl.class.getName());

    private final AsyncAccountPort asyncAccount;
    private final HistorySink history;
    private final OrderHistorySink orderHistory;
    private final TradeHistorySink tradeHistory;
    private final OrderNotificationSink notificationSink;
    private static final int MAX_DENSE_SYMBOL_ID = 65_536;

    private final Map<Integer, EngineSpec> engineSpecs = new LinkedHashMap<>();
    private final Map<Integer, MatchingEngine> engines = new LinkedHashMap<>();
    /** 按 symbolId 直接索引的稠密查找表；常规小 symbolId 热路径不再走 LinkedHashMap。 */
    private final EngineSpec[] engineSpecsBySymbol;
    private final MatchingEngine[] enginesBySymbol;
    /** 全部委托（含冻结中与已生效）。订单是否可撮合、可撤单只由 {@code OrderRecord.status} 区分。 */
    private final Map<Long, OrderRecord> orders;
    /** 当前（非终态）委托索引：userId -> orderId 集合；查询直接读取实时状态，接受旧值/不一致字段。 */
    private final Map<Long, Set<Long>> ordersByUser = new ConcurrentHashMap<>();
    /** 当前（非终态）委托索引：symbolId -> orderId 集合。 */
    private final Map<Integer, Set<Long>> ordersBySymbol = new ConcurrentHashMap<>();
    /** 空集合保留后，索引创建只需一次无捕获静态工厂；add 直接调用线程安全 Set.add。 */
    private static final Function<Long, Set<Long>> USER_INDEX_FACTORY =
            ignored -> ConcurrentHashMap.newKeySet();
    private static final Function<Integer, Set<Long>> SYMBOL_INDEX_FACTORY =
            ignored -> ConcurrentHashMap.newKeySet();
    /** userId -> 装箱 Long 键的有界无锁缓存：避免每单 Long.valueOf(userId)。 */
    private final UserIdKeyCache userIdKeyCache = new UserIdKeyCache();
    /** FREEZE_PENDING 订单数，仅用于观测；订单本身只存放在 {@link #orders}。 */
    private final AtomicInteger freezePendingGauge = new AtomicInteger();
    /**
     * update 线程当前正在撮合的 taker 记录。撮合回调是同步的，{@link #onTrade} 直接复用该
     * 记录，避免每笔成交再做一次 {@code orders.get(takerOrderId)}；仅 update 线程读写。
     */
    private OrderRecord activeTakerRecord;
    private long activeTakerOrderId;
    private volatile boolean settlementFailed;
    private volatile long settleFailures;

    /**
     * 异步模式（并行下单链路的 Order Slot Worker 使用）。
     *
     * @param asyncAccount 只投递命令的账户出口（冻结结果经 {@link #onFreezeAck} 返回；
     *                     结算/解冻不回执）
     */
    public OrderServiceImpl(
            AsyncAccountPort asyncAccount,
            Map<Integer, EngineSpec> engineSpecs,
            HistorySink history) {
        this(asyncAccount, engineSpecs, history,
                OrderHistorySink.NOOP, TradeHistorySink.NOOP);
    }

    /** 异步模式，并指定委托终态历史出口。 */
    public OrderServiceImpl(
            AsyncAccountPort asyncAccount,
            Map<Integer, EngineSpec> engineSpecs,
            HistorySink history,
            OrderHistorySink orderHistory) {
        this(asyncAccount, engineSpecs, history,
                orderHistory, TradeHistorySink.NOOP);
    }

    /** 异步模式，并指定委托终态历史与成交历史出口。 */
    public OrderServiceImpl(
            AsyncAccountPort asyncAccount,
            Map<Integer, EngineSpec> engineSpecs,
            HistorySink history,
            OrderHistorySink orderHistory,
            TradeHistorySink tradeHistory) {
        this(asyncAccount, engineSpecs, history,
                orderHistory, tradeHistory, OrderNotificationSink.NOOP);
    }

    /** 异步模式，并指定委托终态历史、成交历史与委托通知出口。 */
    public OrderServiceImpl(
            AsyncAccountPort asyncAccount,
            Map<Integer, EngineSpec> engineSpecs,
            HistorySink history,
            OrderHistorySink orderHistory,
            TradeHistorySink tradeHistory,
            OrderNotificationSink notificationSink) {
        if (asyncAccount == null) {
            throw new IllegalArgumentException("asyncAccount must not be null");
        }
        // 允许某个 Order Slot 没有交易对（空引擎表）：路由到该 Slot 的委托会被拒绝
        Map<Integer, EngineSpec> specs = engineSpecs == null ? Map.of() : engineSpecs;
        this.asyncAccount = asyncAccount;
        this.history = history == null ? HistorySink.NOOP : history;
        this.orderHistory = orderHistory == null ? OrderHistorySink.NOOP : orderHistory;
        this.tradeHistory = tradeHistory == null ? TradeHistorySink.NOOP : tradeHistory;
        this.notificationSink =
                notificationSink == null ? OrderNotificationSink.NOOP : notificationSink;
        this.orders = new ConcurrentHashMap<>();
        int maxSymbolId = -1;
        for (Integer symbolId : specs.keySet()) {
            if (symbolId != null && symbolId > maxSymbolId) {
                maxSymbolId = symbolId;
            }
        }
        int denseSize = maxSymbolId >= 0 && maxSymbolId < MAX_DENSE_SYMBOL_ID
                ? maxSymbolId + 1 : 0;
        EngineSpec[] specBySymbol = new EngineSpec[denseSize];
        MatchingEngine[] engineBySymbol = new MatchingEngine[denseSize];
        for (Map.Entry<Integer, EngineSpec> entry : specs.entrySet()) {
            Integer symbolId = entry.getKey();
            EngineSpec spec = entry.getValue();
            MatchingEngine engine = new MatchingEngine(
                    symbolId, spec.orderCapacity(), spec.levelCapacity(), this,
                    spec.priceScale(), spec.baseRawScale(), spec.quoteRawScale());
            this.engineSpecs.put(symbolId, spec);
            engines.put(symbolId, engine);
            if (symbolId != null && symbolId >= 0 && symbolId < denseSize) {
                specBySymbol[symbolId] = spec;
                engineBySymbol[symbolId] = engine;
            }
        }
        this.engineSpecsBySymbol = specBySymbol;
        this.enginesBySymbol = engineBySymbol;
    }

    /** 取交易对规格：小 symbolId 走数组，超范围/负值回退冷路径 Map。 */
    private EngineSpec specForSymbol(int symbolId) {
        EngineSpec[] bySymbol = engineSpecsBySymbol;
        if (symbolId >= 0 && symbolId < bySymbol.length) {
            return bySymbol[symbolId];
        }
        return engineSpecs.get(symbolId);
    }

    /** 取撮合引擎：小 symbolId 走数组，超范围/负值回退冷路径 Map。 */
    private MatchingEngine engineForSymbol(int symbolId) {
        MatchingEngine[] bySymbol = enginesBySymbol;
        if (symbolId >= 0 && symbolId < bySymbol.length) {
            return bySymbol[symbolId];
        }
        return engines.get(symbolId);
    }

    // ------------------------------------------------------------------
    // FREEZE_PENDING → 冻结回执 → 撮合/结算
    // ------------------------------------------------------------------

    /**
     * 接收新委托：校验后以 {@code FREEZE_PENDING} 状态写入 {@link #orders}，把冻结请求投递到
     * 该账户所属 Account Slot 队列并立即返回。结果稍后通过 {@code FREEZE_ACK} 回到
     * {@link #onFreezeAck}，再由委托通知出口推送状态变更。
     *
     * <p>不另设 pending 订单表：{@code orders} 同时保存冻结中与已生效订单，靠订单状态区分。
     * insert 线程不检查订单是否重复，每一笔 newOrder 都按新订单处理（orderId 由 WAL 消费线程
     * 随 WAL 序列号自增分配并落盘持久化，全局唯一且重启不回绕；重复请求由外部接入模块拦截）：
     * 只要能冻结成功就进入撮合；校验失败或冻结失败才拒绝。</p>
     */
    @Override
    public void submitAsync(OrderLaneContext context, OrderRequest request, long correlationId) {
        CoreMetrics.orderSubmitted();
        long now = nowMicros();
        int symbolId = request.symbolId();
        EngineSpec spec = specForSymbol(symbolId);
        if (spec == null || engineForSymbol(symbolId) == null) {
            byte reason = RejectReason.INVALID_ORDER.code();
            reject(context, request, reason);
            notifyRejectedRequest(context, request, reason, now);
            return;
        }
        byte reason = validate(request, spec);
        if (reason != RejectReason.NONE.code()) {
            reject(context, request, reason);
            notifyRejectedRequest(context, request, reason, now);
            return;
        }
        OrderRecord record = newRecord(request);
        long orderId = request.orderId();
        long freezeId = orderId;
        record.status = OrderStatus.FREEZE_PENDING.code();
        record.freezeId = freezeId;
        record.correlationId = correlationId;
        int frozenAccountId = record.frozenAccountId;
        long frozenRemaining = record.frozenRemaining;
        orders.put(orderIdKey(record), record);
        indexOrder(record);
        freezePendingGauge.incrementAndGet();
        asyncAccount.freeze(
                context,
                request.userId(),
                orderId,
                freezeId,
                request.symbolId(),
                frozenAccountId,
                frozenRemaining);
    }

    /**
     * 冻结回执：成功进入撮合并通过委托通知出口推送 NEW 通知；失败直接拒绝并推送 REJECTED 通知。
     *
     * <p>Gateway 的同步响应只表示委托请求已入队受理，不代表订单已生效；订单状态/成交结果
     * 由委托通知队列推送。</p>
     *
     * <p>冻结成功只把订单从 {@code FREEZE_PENDING} 改为 {@code NEW} 并进入撮合；冻结失败
     * 把订单标记为 {@code REJECTED}，再从 {@link #orders} 删除。对不存在、不是
     * {@code FREEZE_PENDING} 或 freezeId 不匹配的委托（例如重复/迟到的回执）直接忽略：
     * 资金释放只由 Order 的撤单、撮合拒绝或成交结束路径显式发起，不能根据一条迟到回执盲目解冻。</p>
     */
    @Override
    public void onFreezeAck(
            OrderLaneContext context,
            long orderId,
            long freezeId,
            long userId,
            int symbolId,
            byte result) {
        OrderRecord record = orders.get(orderId);
        if (record == null
                || record.status != OrderStatus.FREEZE_PENDING.code()
                || record.freezeId != freezeId) {
            return;
        }
        freezePendingGauge.decrementAndGet();
        record.updatedAtMicros = nowMicros();
        if (result != AsyncAccountPort.OK) {
            byte reason = accountRejectReason(result);
            record.status = OrderStatus.REJECTED.code();
            reject(context, record, reason);
            removeOrder(record);
            archiveIfTerminal(context, record);
            // freezeAck 失败：委托失败通知（带失败原因）。
            notifyCreated(context, record, reason);
            return;
        }
        // 冻结成功：订单从冻结中变为可撮合、可撤单的有效订单。
        record.status = OrderStatus.NEW.code();
        // 先收集“委托成功（NEW）”通知；随后的撮合更新会以最终成交状态覆盖同一委托。
        notifyCreated(context, record, RejectReason.NONE.code());
        acceptAndMatch(context, record);
    }

    /**
     * 撤单（异步）：只有位于 {@link #orders} 且状态已不是 {@code FREEZE_PENDING} 的委托
     * 才可以撤销。仍在等待冻结回执的订单一律是无效撤单，直接忽略：不改订单、不记拒绝结果、
     * 不占用 correlationId，也不影响之后到达的冻结回执；已被冻结失败删除或未知的委托同样忽略。
     */
    @Override
    public void cancelAsync(
            OrderLaneContext context,
            long orderId,
            long userId,
            int symbolId,
            long correlationId) {
        OrderRecord record = orders.get(orderId);
        if (record == null || record.status == OrderStatus.FREEZE_PENDING.code()) {
            return;
        }
        if (record.userId != userId) {
            rejectUnknown(context, orderId, userId, symbolId);
            return;
        }
        MatchingEngine engine = engineForSymbol(record.symbolId);
        if (engine == null) {
            rejectUnknown(context, orderId, userId, symbolId);
            return;
        }
        if (engine.cancel(orderId) != MatchingEngine.CANCEL_ACCEPTED) {
            rejectUnknown(context, orderId, userId, symbolId);
            return;
        }
        record.updatedAtMicros = nowMicros();
        release(context, record);
        record.status = OrderStatus.CANCELED.code();
        archiveIfTerminal(context, record);
        notifyStatus(context, record, RejectReason.NONE.code());
    }

    // ------------------------------------------------------------------
    // 撮合回调与结算
    // ------------------------------------------------------------------

    @Override
    public void onTrade(
            OrderLaneContext context,
            long tradeId,
            int symbolId,
            long price,
            long quantity,
            long takerOrderId,
            long makerOrderId,
            byte takerSide) {
        OrderRecord taker = activeTakerRecord;
        if (taker == null || activeTakerOrderId != takerOrderId
                || taker.orderId != takerOrderId) {
            taker = orders.get(takerOrderId);
        }
        OrderRecord maker = orders.get(makerOrderId);
        // update 线程在消息入口（onFreezeAck / cancelAsync / onOrderClosed）已为本单赋值
        // updatedAtMicros；成交时直接引用它作为本消息的统一时间戳，不再重复调用 nowMicros()。
        long now = taker != null && taker.updatedAtMicros > 0L
                ? taker.updatedAtMicros
                : nowMicros();
        if (taker != null && taker.updatedAtMicros <= 0L) {
            taker.updatedAtMicros = now;
        }
        if (maker != null) {
            maker.updatedAtMicros = now;
        }
        long amount = tradeAmount(symbolId, price, quantity);
        applyFill(taker, quantity, amount);
        applyFill(maker, quantity, amount);
        CoreMetrics.matchingTrade();
        tradeHistory.onTradeHistory(
                context, tradeId, symbolId, price, quantity, amount,
                takerOrderId, makerOrderId, takerSide, now);
        long takerUserId = taker != null ? taker.userId : 0L;
        long makerUserId = maker != null ? maker.userId : 0L;
        boolean settled = settleTrade(
                context, tradeId, symbolId, price, quantity, amount,
                takerOrderId, makerOrderId, takerUserId, makerUserId, takerSide);
        if (settled) {
            // Order 负责维护每个委托的剩余冻结额；Account 只执行本次实际扣减。
            consumeFrozen(taker, quantity, amount);
            consumeFrozen(maker, quantity, amount);
            // 买单可能按优于限价的价格成交，完全成交后把多冻结的余额释放回可用。
            releaseIfFilled(context, taker);
            releaseIfFilled(context, maker);
            // 买卖双方都可能在本次成交后进入终态（吃单完全成交或挂单被吃完），各自只归档一次。
            archiveIfTerminal(context, taker);
            archiveIfTerminal(context, maker);
        }
        // 撮合更新了吃单与挂单双方的状态：取出本批次已有通知消息复用并累加成交量/金额、
        // 更新为部分成交/完全成交；挂单方若本批次没有通知消息（跨批次挂单）则新建一条。
        notifyFill(context, taker, quantity, amount);
        notifyFill(context, maker, quantity, amount);
    }

    /** 兼容旧 TradeSink 调用：无 lane 上下文。 */
    @Override
    public void onTrade(
            long tradeId,
            int symbolId,
            long price,
            long quantity,
            long takerOrderId,
            long makerOrderId,
            byte takerSide) {
        onTrade(null, tradeId, symbolId, price, quantity,
                takerOrderId, makerOrderId, takerSide);
    }

    /**
     * 撮合过程中挂单剩余量变成微尘被引擎移除：按终态收尾（CANCELED）并退回未使用冻结。
     */
    @Override
    public void onOrderClosed(OrderLaneContext context, long orderId) {
        OrderRecord record = orders.get(orderId);
        if (record == null || record.archived) {
            return;
        }
        record.updatedAtMicros = nowMicros();
        release(context, record);
        record.status = OrderStatus.CANCELED.code();
        archiveIfTerminal(context, record);
        notifyStatus(context, record, RejectReason.NONE.code());
    }

    /** 兼容旧 TradeSink 调用：无 lane 上下文。 */
    @Override
    public void onOrderClosed(long orderId) {
        onOrderClosed(null, orderId);
    }

    /** 以数量为基准的成交金额：floor(price × quantity)（精度由交易对 EngineSpec 决定）。 */
    private long tradeAmount(int symbolId, long price, long quantity) {
        EngineSpec spec = specForSymbol(symbolId);
        if (spec == null) {
            return Math.multiplyExact(price, quantity);
        }
        return Amounts.floorAmount(
                price, quantity, spec.priceScale(), spec.baseRawScale(), spec.quoteRawScale());
    }

    private static void applyFill(OrderRecord record, long quantity, long amount) {
        if (record == null) {
            return;
        }
        record.filledQuantity += quantity;
        record.filledAmount += amount;
        record.status = statusFor(record.filledQuantity, record.quantity);
    }

    /**
     * 成交结算：把买卖双方各自的“扣冻结币种账户 + 入账币种账户”显式发送给 Account。
     * Account 不根据 symbol/side 推导任何信息。
     *
     * @return true 表示结算命令已投递给 Account
     */
    private boolean settleTrade(
            OrderLaneContext context,
            long tradeId,
            int symbolId,
            long price,
            long quantity,
            long amount,
            long takerOrderId,
            long makerOrderId,
            long takerUserId,
            long makerUserId,
            byte takerSide) {
        EngineSpec spec = specForSymbol(symbolId);
        if (spec == null) {
            failSettlement("unknown symbol " + symbolId, tradeId);
            return false;
        }
        boolean takerIsBuyer = takerSide == Side.BUY.code();
        long buyerOrderId = takerIsBuyer ? takerOrderId : makerOrderId;
        long buyerUserId = takerIsBuyer ? takerUserId : makerUserId;
        long sellerOrderId = takerIsBuyer ? makerOrderId : takerOrderId;
        long sellerUserId = takerIsBuyer ? makerUserId : takerUserId;
        if (buyerUserId <= 0L || sellerUserId <= 0L) {
            failSettlement("unknown account (buyer=" + buyerUserId
                    + ", seller=" + sellerUserId + ")", tradeId);
            return false;
        }
        int baseAccount = spec.baseAccountId();
        int quoteAccount = spec.quoteAccountId();
        asyncAccount.settleFill(
                context,
                buyerUserId, tradeId, buyerOrderId,
                quoteAccount, amount, baseAccount, quantity);
        asyncAccount.settleFill(
                context,
                sellerUserId, tradeId, sellerOrderId,
                baseAccount, quantity, quoteAccount, amount);
        return true;
    }

    private void failSettlement(String detail, long tradeId) {
        settleFailures++;
        settlementFailed = true;
        LOG.log(Level.WARNING, "cannot settle trade {0}: {1}", tradeId, detail);
    }

    /**
     * 扣减委托在 Account 中对应的剩余冻结额。买单按成交金额（floor(price × quantity)）扣，
     * 卖单按成交量扣；Account 只看到币种账户与金额。
     */
    private static void consumeFrozen(OrderRecord record, long quantity, long amount) {
        if (record == null) {
            return;
        }
        long debit = record.side == Side.BUY.code() ? amount : quantity;
        record.frozenRemaining = Math.max(0L, record.frozenRemaining - debit);
    }

    private void releaseIfFilled(OrderLaneContext context, OrderRecord record) {
        if (record != null
                && record.status == OrderStatus.FILLED.code()
                && record.frozenRemaining > 0L) {
            release(context, record);
        }
    }

    // ------------------------------------------------------------------
    // 内部工具
    // ------------------------------------------------------------------

    /** 撮合一张已冻结的委托（终态结果不再回传 Gateway；拒绝时已写入 history）。 */
    private void acceptAndMatch(OrderLaneContext context, OrderRecord record) {
        MatchingEngine engine = engineForSymbol(record.symbolId);
        settlementFailed = false;
        long budget = record.orderType == OrderType.MARKET.code()
                && record.side == Side.BUY.code()
                ? record.requestedAmount
                : 0L;
        OrderRecord previousTaker = activeTakerRecord;
        long previousTakerOrderId = activeTakerOrderId;
        activeTakerRecord = record;
        activeTakerOrderId = record.orderId;
        byte submitResult;
        try {
            submitResult = engine.submit(
                    context,
                    record.orderId,
                    record.userId,
                    record.side,
                    record.orderType,
                    record.price,
                    record.quantity,
                    budget);
        } finally {
            activeTakerRecord = previousTaker;
            activeTakerOrderId = previousTakerOrderId;
        }
        if (submitResult != MatchingEngine.SUBMIT_ACCEPTED) {
            byte reason = submitRejectReason(submitResult);
            record.status = OrderStatus.REJECTED.code();
            release(context, record);
            // 先发布结果再移除活动委托，与 onFreezeAck 拒绝路径保持相同顺序。
            reject(context, record, reason);
            removeOrder(record);
            archiveIfTerminal(context, record);
            notifyStatus(context, record, reason);
            return;
        }
        record.status = statusFor(record.filledQuantity, record.quantity);
        long remaining = record.quantity - record.filledQuantity;
        boolean notifyCanceled = false;
        if (remaining > 0L && !engine.isResting(record.orderId)) {
            // 市价单 IOC 未成交部分、金额驱动的市价买预算耗尽、或限价单微尘剩余：不挂单，
            // 退回未使用冻结。有成交的保留成交状态（PARTIALLY_FILLED），不按订单取消处理；
            // 完全未成交才按取消处理。
            release(context, record);
            if (record.filledQuantity > 0L) {
                archiveClosed(context, record);
            } else {
                record.status = OrderStatus.CANCELED.code();
                archiveIfTerminal(context, record);
                notifyCanceled = true;
            }
        } else {
            archiveIfTerminal(context, record);
        }
        if (notifyCanceled) {
            // 无成交的 IOC/市价单按取消收尾：把本批次已有通知消息更新为 CANCELED。
            notifyStatus(context, record, RejectReason.NONE.code());
        }
    }

    /**
     * 按 Order 自己维护的剩余冻结额发起释放；Account 不查询订单，也不保存冻结记录。
     */
    private void release(OrderLaneContext context, OrderRecord record) {
        long amount = record.frozenRemaining;
        if (amount <= 0L) {
            return;
        }
        record.frozenRemaining = 0L;
        asyncAccount.release(
                context, record.userId, record.orderId, record.frozenAccountId, amount);
    }

    /** 拒绝路径统一埋点：记录被拒委托（含原始尝试价格/数量）。 */
    private void reject(OrderLaneContext context, OrderRequest request, byte reason) {
        history.onReject(
                context,
                request.orderId(), request.userId(), request.symbolId(), request.side(),
                reason, request.price(), request.quantity(), nowMicros());
    }

    /** 已建订单记录后的拒绝路径；订单已从 orders 删除或从未进入撮合时，结果写入历史表。 */
    private void reject(OrderLaneContext context, OrderRecord record, byte reason) {
        history.onReject(
                context,
                record.orderId, record.userId, record.symbolId, record.side,
                reason, record.price, record.quantity, record.updatedAtMicros);
    }

    /**
     * 撤单请求级拒绝（非本人、交易对引擎缺失或订单已不在引擎中）：写入拒绝历史，并向请求方
     * 推送一条 REJECTED 委托通知（原因 {@link RejectReason#UNKNOWN_ORDER}）。
     */
    private void rejectUnknown(
            OrderLaneContext context, long orderId, long userId, int symbolId) {
        long now = nowMicros();
        history.onReject(
                context,
                orderId, userId, symbolId, (byte) 0,
                RejectReason.UNKNOWN_ORDER.code(), 0L, 0L, now);
        notificationSink.onRequestRejected(
                context,
                orderId, userId, symbolId, RejectReason.UNKNOWN_ORDER.code(),
                0L, now, 0L, now, "");
    }

    private static long nowMicros() {
        return HighResClock.epochMicros();
    }

    /** 读取 Gateway 打标的单调时间戳；无标记（旧请求/测试占位值）返回 0 走 epoch 兼容回退。 */
    private static long submittedNanosOf(OrderRequest request) {
        long raw = request.timestamp();
        return HighResClock.isTaggedMonotonic(raw)
                ? HighResClock.untagMonotonicNanos(raw)
                : 0L;
    }

    /**
     * 冻结成功或冻结失败：写出该委托在本批次的一条通知消息（NEW 或 REJECTED）。
     * 外层不再构造临时 {@link OrderNotificationRecord}，由通知出口按订单状态直接生成/更新
     * 批次内可复用的通知消息。
     */
    private void notifyCreated(
            OrderLaneContext context, OrderRecord record, byte rejectReason) {
        notifyOrderState(context, record, rejectReason, true);
    }

    /** 拒单/撤单/尘量关闭/无成交 IOC 取消等非成交状态更新：复用同 orderId 已有通知消息原地更新。 */
    private void notifyStatus(
            OrderLaneContext context, OrderRecord record, byte rejectReason) {
        notifyOrderState(context, record, rejectReason, false);
    }

    private void notifyOrderState(
            OrderLaneContext context,
            OrderRecord record, byte rejectReason, boolean created) {
        if (record == null) {
            return;
        }
        long updatedAt = record.updatedAtMicros;
        if (created) {
            notificationSink.onOrderCreated(context, record, rejectReason, updatedAt);
        } else {
            notificationSink.onOrderStatus(context, record, rejectReason, updatedAt);
        }
    }

    /**
     * 成交通知（taker/maker）：把本次成交量/成交金额交给通知出口，复用本批次已有通知消息
     * 修改状态为部分成交/完全成交并累加成交量/金额；跨批次挂单等无已有消息时由出口新建。
     */
    private void notifyFill(
            OrderLaneContext context,
            OrderRecord record, long fillQuantity, long fillAmount) {
        if (record == null) {
            return;
        }
        notificationSink.onOrderFill(
                context, record, fillQuantity, fillAmount, record.updatedAtMicros);
    }

    /**
     * 下单校验/路由失败的委托通知：尚未进入 {@link #orders}，直接按请求构造 REJECTED 记录，
     * 让用户同样能得到“订单失败”的高精度时间通知。
     */
    private void notifyRejectedRequest(
            OrderLaneContext context,
            OrderRequest request, byte rejectReason, long eventMicros) {
        long submittedAt;
        long submittedNanos = submittedNanosOf(request);
        if (submittedNanos > 0L) {
            submittedAt = HighResClock.epochMicrosOf(submittedNanos);
        } else {
            submittedAt = HighResClock.normalizeEpochMicros(request.timestamp());
            if (submittedAt <= 0L) {
                submittedAt = eventMicros;
            }
        }
        notificationSink.onRequestRejected(
                context,
                request.orderId(),
                request.userId(),
                request.symbolId(),
                rejectReason,
                Math.max(0L, request.quantity()),
                submittedAt,
                submittedNanos,
                eventMicros,
                request.clientOrderId() == null ? "" : request.clientOrderId());
    }

    /**
     * 委托进入终态后只向 {@link OrderHistorySink} 发一条历史记录。可以是 FILLED、
     * CANCELED 或 REJECTED；非终态不产生记录。所有终态都不再可撮合、可撤单，
     * 因此统一生成终态历史记录并从活动 {@link #orders} 表移除。
     */
    private void archiveIfTerminal(OrderLaneContext context, OrderRecord record) {
        if (record == null || record.archived) {
            return;
        }
        byte status = record.status;
        if (status != OrderStatus.FILLED.code()
                && status != OrderStatus.CANCELED.code()
                && status != OrderStatus.REJECTED.code()) {
            return;
        }
        archiveRecord(context, record, status);
    }

    /**
     * IOC/市价单有成交但剩余部分不挂簿时的收尾：保留 PARTIALLY_FILLED 成交状态，
     * 不再按 CANCELED 处理，但该委托已无后续成交可能，仍强制移出活动委托并写出终态历史。
     */
    private void archiveClosed(OrderLaneContext context, OrderRecord record) {
        if (record == null || record.archived) {
            return;
        }
        archiveRecord(context, record, record.status);
    }

    private void archiveRecord(
            OrderLaneContext context, OrderRecord record, byte status) {
        record.archived = true;
        removeOrder(record);
        orderHistory.onOrderHistory(
                context,
                record.orderId,
                record.userId,
                record.symbolId,
                record.side,
                status,
                record.price,
                record.quantity,
                record.filledQuantity,
                record.quantity - record.filledQuantity,
                record.createdAtMicros,
                record.updatedAtMicros);
    }

    // ------------------------------------------------------------------
    // 实时委托查询（userId / symbolId 索引，只读）
    // ------------------------------------------------------------------

    private void indexOrder(OrderRecord record) {
        Long orderKey = orderIdKey(record);
        Long userKey = userIdKey(record);
        // removeOrder 已保留空集合，集合对象不再被删除；只有首次创建需要 computeIfAbsent
        // 原子占位，后续直接 get + Set.add，避免每单 CHM.compute 与 ThreadLocal 暂存键。
        Set<Long> userIds = ordersByUser.get(userKey);
        if (userIds == null) {
            userIds = ordersByUser.computeIfAbsent(userKey, USER_INDEX_FACTORY);
        }
        userIds.add(orderKey);
        Set<Long> symbolIds = ordersBySymbol.get(record.symbolId);
        if (symbolIds == null) {
            symbolIds = ordersBySymbol.computeIfAbsent(record.symbolId, SYMBOL_INDEX_FACTORY);
        }
        symbolIds.add(orderKey);
    }

    /** 从活动 orders 移除委托，并同步清理 userId/symbolId 实时查询索引。 */
    private void removeOrder(OrderRecord record) {
        Long orderKey = orderIdKey(record);
        orders.remove(orderKey, record);
        Long userKey = userIdKey(record);
        Set<Long> userIds = ordersByUser.get(userKey);
        if (userIds != null) {
            // 保留空集合以便同一用户下一批订单复用，避免 removeOrder 删除后
            // indexOrder 再次 newKeySet()/扩容导致 CHM 频繁 transfer 与节点分配。
            userIds.remove(orderKey);
        }
        Set<Long> symbolIds = ordersBySymbol.get(record.symbolId);
        if (symbolIds != null) {
            // 与 ordersByUser 同样保留空集合，避免同一交易对反复删除/重建集合。
            symbolIds.remove(orderKey);
        }
    }

    /** 返回可复用的装箱 orderId；仅在缺失或不一致（如旧快照/测试直接构造）时补建。 */
    private static Long orderIdKey(OrderRecord record) {
        Long key = record.orderIdKey;
        if (key == null || key.longValue() != record.orderId) {
            key = Long.valueOf(record.orderId);
            record.orderIdKey = key;
        }
        return key;
    }

    /** 返回可复用的装箱 userId；仅在缺失或不一致时从共享缓存补建。 */
    private Long userIdKey(OrderRecord record) {
        Long key = record.userIdKey;
        if (key == null || key.longValue() != record.userId) {
            key = userIdKeyCache.get(record.userId);
            record.userIdKey = key;
        }
        return key;
    }

    /**
     * 前端用户查询：候选集合只能来自 {@link #ordersByUser}，不允许回退到交易对索引或全量 orders。
     * userId 非法（<= 0）时直接返回空结果，避免误查其他用户或全市场委托。
     */
    @Override
    public OrderQueryResult queryUserOrders(
            long userId, int symbolId, int statusMask, int offset, int limit) {
        if (userId <= 0L) {
            return OrderQueryResult.empty();
        }
        Set<Long> ids = ordersByUser.get(userId);
        if (ids == null || ids.isEmpty()) {
            return OrderQueryResult.empty();
        }
        return queryFromCandidates(ids, userId, symbolId, statusMask, offset, limit);
    }

    /**
     * 后台查询：
     * <ul>
     *   <li>仅 symbolId：候选来自 {@link #ordersBySymbol}；</li>
     *   <li>仅 userId：候选来自 {@link #ordersByUser}；</li>
     *   <li>两者都有：两个索引集合中取较小的一个遍历，避免扫大集或多集；</li>
     *   <li>两者都无：后台全量查询，遍历 {@link #orders}。</li>
     * </ul>
     */
    @Override
    public OrderQueryResult queryAdminOrders(
            int symbolId, long userId, int statusMask, int offset, int limit) {
        Collection<Long> candidates;
        if (symbolId > 0 && userId > 0L) {
            Set<Long> byUser = ordersByUser.get(userId);
            if (byUser == null || byUser.isEmpty()) {
                return OrderQueryResult.empty();
            }
            Set<Long> bySymbol = ordersBySymbol.get(symbolId);
            if (bySymbol == null || bySymbol.isEmpty()) {
                return OrderQueryResult.empty();
            }
            candidates = byUser.size() <= bySymbol.size() ? byUser : bySymbol;
        } else if (symbolId > 0) {
            Set<Long> ids = ordersBySymbol.get(symbolId);
            if (ids == null || ids.isEmpty()) {
                return OrderQueryResult.empty();
            }
            candidates = ids;
        } else if (userId > 0L) {
            Set<Long> ids = ordersByUser.get(userId);
            if (ids == null || ids.isEmpty()) {
                return OrderQueryResult.empty();
            }
            candidates = ids;
        } else {
            candidates = orders.keySet();
        }
        return queryFromCandidates(candidates, userId, symbolId, statusMask, offset, limit);
    }

    /**
     * 在给定的唯一候选 orderId 集合内按 userId/symbolId/statusMask 过滤、按 orderId 倒序分页。
     *
     * <p>直接读取 {@link #orders} 中 {@code OrderRecord} 的实时字段，不构造一致性快照：
     * 并发成交/撤单时字段可能是旧值或彼此不一致，实时查询接受该弱一致结果。</p>
     */
    private OrderQueryResult queryFromCandidates(
            Collection<Long> candidates,
            long userId,
            int symbolId,
            int statusMask,
            int offset,
            int limit) {
        if (candidates.isEmpty()) {
            return OrderQueryResult.empty();
        }
        int skipCount = Math.max(0, offset);
        int maxResults = Math.max(0, limit);
        // 只对满足全部条件的委托排序/分页，避免对候选集中被过滤掉的记录做无谓排序。
        List<OrderRecord> matched = new ArrayList<>(Math.min(candidates.size(), 16));
        for (Long orderId : candidates) {
            OrderRecord record = orders.get(orderId);
            if (record == null) {
                continue;
            }
            if (userId > 0L && record.userId != userId) {
                continue;
            }
            if (symbolId > 0 && record.symbolId != symbolId) {
                continue;
            }
            if (statusMask != 0 && (statusMask & (1 << record.status)) == 0) {
                continue;
            }
            matched.add(record);
        }
        int total = matched.size();
        if (total == 0 || maxResults == 0 || skipCount >= total) {
            return new OrderQueryResult(List.of(), total);
        }
        matched.sort((left, right) -> Long.compare(right.orderId, left.orderId));
        int to = total - skipCount <= maxResults ? total : skipCount + maxResults;
        List<OrderSummary> page = new ArrayList<>(to - skipCount);
        for (int i = skipCount; i < to; i++) {
            OrderRecord record = matched.get(i);
            page.add(new OrderSummary(
                    record.orderId,
                    record.userId,
                    record.symbolId,
                    record.side,
                    record.price,
                    record.quantity,
                    record.filledQuantity,
                    record.quantity - record.filledQuantity,
                    record.status,
                    record.createdAtMicros));
        }
        return new OrderQueryResult(page, total);
    }

    private OrderRecord newRecord(OrderRequest request) {
        OrderRecord record = new OrderRecord();
        record.orderId = request.orderId();
        record.userId = request.userId();
        record.orderIdKey = Long.valueOf(record.orderId);
        record.userIdKey = userIdKeyCache.get(record.userId);
        record.symbolId = request.symbolId();
        record.side = request.side();
        record.orderType = request.orderType();
        record.price = request.price();
        record.quantity = request.quantity();
        record.requestedAmount = request.amount();
        record.clientOrderId = request.clientOrderId() == null ? "" : request.clientOrderId();
        record.status = OrderStatus.NEW.code();
        long now = nowMicros();
        record.createdAtMicros = now;
        long submittedNanos = submittedNanosOf(request);
        record.submittedAtNanos = submittedNanos;
        if (submittedNanos > 0L) {
            record.submittedAtMicros = HighResClock.epochMicrosOf(submittedNanos);
        } else {
            long submittedAt = HighResClock.normalizeEpochMicros(request.timestamp());
            record.submittedAtMicros = submittedAt > 0L ? submittedAt : now;
        }
        initializeFrozen(record, specForSymbol(request.symbolId()));
        return record;
    }

    private static void initializeFrozen(OrderRecord record, EngineSpec spec) {
        if (spec == null) {
            throw new IllegalArgumentException(
                    "missing account mapping for symbolId " + record.symbolId);
        }
        if (record.side == Side.BUY.code()) {
            record.frozenAccountId = spec.quoteAccountId();
            if (record.orderType == OrderType.MARKET.code()) {
                // 市价买入冻结请求携带的计价币预算，撮合按实际成交金额消耗，余量退回。
                record.frozenRemaining = record.requestedAmount;
            } else {
                // 限价买冻结按 ceil：冻结金额不小于精确金额，多笔 floor 成交一定不会超过冻结。
                record.frozenRemaining = Amounts.ceilAmount(
                        record.price, record.quantity,
                        spec.priceScale(), spec.baseRawScale(), spec.quoteRawScale());
            }
        } else if (record.side == Side.SELL.code()) {
            record.frozenAccountId = spec.baseAccountId();
            record.frozenRemaining = record.quantity;
        } else {
            throw new IllegalArgumentException("invalid side: " + record.side);
        }
    }


    private static byte validate(OrderRequest request, EngineSpec spec) {
        if (request.orderId() <= 0L
                || request.userId() <= 0L
                || request.quantity() <= 0L
                || (request.side() != Side.BUY.code() && request.side() != Side.SELL.code())) {
            return RejectReason.INVALID_ORDER.code();
        }
        byte orderType = request.orderType();
        if (orderType == OrderType.LIMIT.code()) {
            // 限价：价格必须 > 0；不允许携带市价买预算 amount。
            if (request.price() <= 0L || request.amount() != 0L) {
                return RejectReason.INVALID_ORDER.code();
            }
            try {
                Amounts.ceilAmount(
                        request.price(), request.quantity(),
                        spec.priceScale(), spec.baseRawScale(), spec.quoteRawScale());
            } catch (ArithmeticException e) {
                return RejectReason.INVALID_ORDER.code();
            }
        } else if (orderType == OrderType.MARKET.code()) {
            // 市价：价格固定为 0；市价买必须携带计价币预算，市价卖不允许携带。
            if (request.price() != 0L) {
                return RejectReason.INVALID_ORDER.code();
            }
            if (request.side() == Side.BUY.code()) {
                if (request.amount() <= 0L) {
                    return RejectReason.INVALID_ORDER.code();
                }
            } else if (request.amount() != 0L) {
                return RejectReason.INVALID_ORDER.code();
            }
        } else {
            return RejectReason.INVALID_ORDER.code();
        }
        return RejectReason.NONE.code();
    }

    private static byte statusFor(long filled, long quantity) {
        if (filled <= 0L) {
            return OrderStatus.NEW.code();
        }
        if (filled >= quantity) {
            return OrderStatus.FILLED.code();
        }
        return OrderStatus.PARTIALLY_FILLED.code();
    }

    private static byte accountRejectReason(byte accountResult) {
        return accountResult == AsyncAccountPort.INSUFFICIENT_FUNDS
                ? RejectReason.INSUFFICIENT_FUNDS.code()
                : RejectReason.INVALID_ORDER.code();
    }

    private static byte submitRejectReason(byte submitResult) {
        return switch (submitResult) {
            case MatchingEngine.SUBMIT_REJECTED_DUPLICATE -> RejectReason.DUPLICATE_ORDER.code();
            case MatchingEngine.SUBMIT_REJECTED_CAPACITY -> RejectReason.QUEUE_FULL.code();
            default -> RejectReason.INVALID_ORDER.code();
        };
    }

    // ------------------------------------------------------------------
    // 备份模式内存记录导出/恢复（备份线程写明文 JSON 用）
    // ------------------------------------------------------------------

    /** 导出当前内存记录集：活动委托记录 + 各交易对撮合订单簿记录。 */
    public OrderBackupState exportBackupState() {
        List<OrderRecord> snapshot = new ArrayList<>(orders.values());
        snapshot.sort((left, right) -> Long.compare(left.orderId, right.orderId));
        List<OrderBackupState.OrderEntry> entries = new ArrayList<>(snapshot.size());
        for (OrderRecord record : snapshot) {
            entries.add(new OrderBackupState.OrderEntry(
                    record.orderId,
                    record.userId,
                    record.symbolId,
                    record.side,
                    record.orderType,
                    record.price,
                    record.quantity,
                    record.requestedAmount,
                    record.filledQuantity,
                    record.filledAmount,
                    record.status,
                    record.frozenAccountId,
                    record.frozenRemaining,
                    record.freezeId,
                    record.correlationId,
                    record.createdAtMicros,
                    record.submittedAtMicros,
                    record.updatedAtMicros,
                    record.archived,
                    record.clientOrderId));
        }
        List<Integer> symbols = new ArrayList<>(engines.keySet());
        symbols.sort(Integer::compare);
        List<MatchingEngine.EngineState> books = new ArrayList<>(symbols.size());
        for (Integer symbolId : symbols) {
            books.add(engines.get(symbolId).exportState());
        }
        return new OrderBackupState(entries, books);
    }

    /**
     * 从备份内存记录集恢复委托与撮合订单簿：先整体校验并重建，校验全部通过后才替换内存，
     * 避免恢复失败留下半状态。
     */
    public void restoreBackupState(OrderBackupState state) {
        if (state == null) {
            throw new WalCorruptionException("order backup state must not be null");
        }
        List<OrderBackupState.OrderEntry> orderEntries = state.orders();
        List<MatchingEngine.EngineState> bookStates = state.books();
        if (orderEntries == null || bookStates == null) {
            throw new WalCorruptionException("order backup state missing orders/books");
        }
        Map<Integer, MatchingEngine.EngineState> booksBySymbol = new HashMap<>();
        for (MatchingEngine.EngineState bookState : bookStates) {
            if (bookState == null) {
                throw new WalCorruptionException("order backup state contains null book");
            }
            EngineSpec spec = specForSymbol(bookState.symbolId());
            if (spec == null || engineForSymbol(bookState.symbolId()) == null) {
                throw new WalCorruptionException(
                        "order backup state has unknown symbol: " + bookState.symbolId());
            }
            if (booksBySymbol.put(bookState.symbolId(), bookState) != null) {
                throw new WalCorruptionException(
                        "order backup state has duplicate symbol: " + bookState.symbolId());
            }
        }
        Map<Long, OrderRecord> restoredOrders = new HashMap<>(orderEntries.size() * 2);
        for (OrderBackupState.OrderEntry entry : orderEntries) {
            if (entry == null) {
                throw new WalCorruptionException("order backup state contains null order");
            }
            if (entry.orderId() <= 0L || entry.userId() <= 0L) {
                throw new WalCorruptionException(
                        "invalid order id/user in order backup state: orderId=" + entry.orderId());
            }
            EngineSpec spec = specForSymbol(entry.symbolId());
            if (spec == null || engineForSymbol(entry.symbolId()) == null) {
                throw new WalCorruptionException(
                        "unknown symbol in order backup state: " + entry.symbolId());
            }
            if (entry.quantity() <= 0L
                    || entry.filledQuantity() < 0L
                    || entry.filledAmount() < 0L
                    || entry.submittedAtMicros() < 0L
                    || entry.filledQuantity() >= entry.quantity()
                    || (entry.side() != Side.BUY.code() && entry.side() != Side.SELL.code())
                    || (entry.orderType() != OrderType.LIMIT.code()
                            && entry.orderType() != OrderType.MARKET.code())
                    || entry.status() == OrderStatus.FILLED.code()
                    || entry.status() == OrderStatus.CANCELED.code()
                    || entry.status() == OrderStatus.REJECTED.code()
                    || entry.status() < OrderStatus.NEW.code()
                    || entry.status() > OrderStatus.FREEZE_PENDING.code()) {
                throw new WalCorruptionException(
                        "invalid order entry in order backup state: orderId=" + entry.orderId());
            }
            if (entry.frozenAccountId() < 0 || entry.frozenRemaining() < 0L) {
                throw new WalCorruptionException(
                        "invalid frozen state in order backup state: orderId=" + entry.orderId());
            }
            OrderRecord record = new OrderRecord();
            record.orderId = entry.orderId();
            record.userId = entry.userId();
            record.orderIdKey = Long.valueOf(record.orderId);
            record.userIdKey = userIdKeyCache.get(record.userId);
            record.symbolId = entry.symbolId();
            record.side = entry.side();
            record.orderType = entry.orderType();
            record.price = entry.price();
            record.quantity = entry.quantity();
            record.requestedAmount = entry.requestedAmount();
            record.filledQuantity = entry.filledQuantity();
            record.filledAmount = entry.filledAmount();
            record.status = entry.status();
            record.frozenAccountId = entry.frozenAccountId();
            record.frozenRemaining = entry.frozenRemaining();
            record.freezeId = entry.freezeId();
            record.correlationId = entry.correlationId();
            record.createdAtMicros = entry.createdAtMicros();
            record.submittedAtMicros = entry.submittedAtMicros() > 0L
                    ? entry.submittedAtMicros()
                    : entry.createdAtMicros();
            // 重启后旧进程的 nanoTime 参考可能失效：仅保留 epoch 微秒，延迟回退到墙钟差值。
            record.submittedAtNanos = 0L;
            record.updatedAtMicros = entry.updatedAtMicros();
            record.archived = entry.archived();
            record.clientOrderId = entry.clientOrderId();
            if (restoredOrders.putIfAbsent(record.orderIdKey, record) != null) {
                throw new WalCorruptionException(
                        "duplicate order in order backup state: " + record.orderId);
            }
        }
        for (MatchingEngine.EngineState bookState : bookStates) {
            for (MatchingEngine.OrderState resting : bookState.orders()) {
                if (resting == null) {
                    throw new WalCorruptionException(
                            "null resting order in order backup state symbol="
                                    + bookState.symbolId());
                }
                OrderRecord record = restoredOrders.get(resting.orderId());
                if (record == null
                        || record.symbolId != bookState.symbolId()
                        || record.userId != resting.userId()
                        || record.side != resting.side()
                        || record.price != resting.price()
                        || record.quantity != resting.quantity()
                        || record.filledQuantity != resting.filledQuantity()) {
                    throw new WalCorruptionException(
                            "order book entry does not match order record: orderId="
                                    + resting.orderId());
                }
            }
        }
        Map<Integer, MatchingEngine> restoredEngines = new LinkedHashMap<>();
        for (Map.Entry<Integer, MatchingEngine> entry : engines.entrySet()) {
            Integer symbolId = entry.getKey();
            EngineSpec spec = specForSymbol(symbolId);
            MatchingEngine.EngineState bookState = booksBySymbol.get(symbolId);
            MatchingEngine engine = bookState == null
                    ? new MatchingEngine(
                            symbolId, spec.orderCapacity(), spec.levelCapacity(), this,
                            spec.priceScale(), spec.baseRawScale(), spec.quoteRawScale())
                    : MatchingEngine.fromState(
                            bookState, spec.orderCapacity(), spec.levelCapacity(), this,
                            spec.priceScale(), spec.baseRawScale(), spec.quoteRawScale());
            restoredEngines.put(symbolId, engine);
        }
        engines.clear();
        engines.putAll(restoredEngines);
        java.util.Arrays.fill(enginesBySymbol, null);
        for (Map.Entry<Integer, MatchingEngine> entry : restoredEngines.entrySet()) {
            Integer symbolId = entry.getKey();
            if (symbolId != null && symbolId >= 0 && symbolId < enginesBySymbol.length) {
                enginesBySymbol[symbolId] = entry.getValue();
            }
        }
        orders.clear();
        orders.putAll(restoredOrders);
        ordersByUser.clear();
        ordersBySymbol.clear();
        int pending = 0;
        for (OrderRecord record : restoredOrders.values()) {
            indexOrder(record);
            if (record.status == OrderStatus.FREEZE_PENDING.code()) {
                pending++;
            }
        }
        freezePendingGauge.set(pending);
        settlementFailed = false;
        settleFailures = 0L;
    }

    // ------------------------------------------------------------------
    // 观测
    // ------------------------------------------------------------------

    @Override
    public boolean hasSettlementFailure() {
        return settlementFailed || settleFailures > 0L;
    }

    /** 冻结中的委托数（{@code FREEZE_PENDING}）；订单本身只保存在 {@link #orders}。 */
    @Override
    public int pendingFreezeCount() {
        return freezePendingGauge.get();
    }

    @Override
    public long settlementFailureCount() {
        return settleFailures;
    }

    /** Modify is not part of the phase-5 MVP and is rejected explicitly. */
    @Override
    public OrderResult modify(long orderId, long userId, int symbolId) {
        history.onReject(null, orderId, userId, symbolId, (byte) 0,
                RejectReason.INVALID_ORDER.code(), 0L, 0L, nowMicros());
        return OrderResult.rejected(orderId, userId, symbolId, RejectReason.INVALID_ORDER.code());
    }

    @Override
    public List<Integer> symbolIds() {
        return List.copyOf(engines.keySet());
    }

    @Override
    public long bookVersion(int symbolId) {
        MatchingEngine engine = engineForSymbol(symbolId);
        return engine == null ? 0L : engine.bookVersion();
    }

    /**
     * 读取前 {@code depth} 档盘口快照。只允许 update 线程（OrderBook 单写者）调用；
     * 由 Order Slot update 线程在批次撮合结束后为本批盘口变化的交易对生成快照。
     */
    @Override
    public OrderBookSnapshot depthSnapshot(int symbolId, int depth, long timestampMicros) {
        MatchingEngine engine = engineForSymbol(symbolId);
        if (engine == null) {
            return null;
        }
        int limit = Math.max(1, depth);
        int bidCount = Math.min(limit, engine.bidLevelCount());
        int askCount = Math.min(limit, engine.askLevelCount());
        List<OrderBookSnapshot.Level> bids = new ArrayList<>(bidCount);
        for (int i = 0; i < bidCount; i++) {
            bids.add(new OrderBookSnapshot.Level(
                    engine.bidPriceAt(i), engine.bidQuantityAt(i), engine.bidOrderCountAt(i)));
        }
        List<OrderBookSnapshot.Level> asks = new ArrayList<>(askCount);
        for (int i = 0; i < askCount; i++) {
            asks.add(new OrderBookSnapshot.Level(
                    engine.askPriceAt(i), engine.askQuantityAt(i), engine.askOrderCountAt(i)));
        }
        return new OrderBookSnapshot(
                symbolId, engine.bookVersion(), timestampMicros, bids, asks);
    }

    /**
     * 有界无锁 userId -> 装箱 Long 缓存（开放寻址 + 线性探测，表满或探测超限回退
     * {@code Long.valueOf}，不阻塞、不扩容）。并发写入同一空槽时 CAS 失败后重新读取该槽
     * 比较值：相等则复用，不等则继续探测；所有写入的 Long 值都等于 userId，因此读取方无须
     * 额外同步即可安全共享。
     */
    private static final class UserIdKeyCache {
        private static final int TABLE_SIZE = 2048;
        private static final int MAX_PROBE = 8;
        private static final int MASK = TABLE_SIZE - 1;
        private final AtomicReferenceArray<Long> table = new AtomicReferenceArray<>(TABLE_SIZE);

        Long get(long userId) {
            int slot = mix(userId) & MASK;
            for (int probe = 0; probe < MAX_PROBE; probe++) {
                Long existing = table.get(slot);
                if (existing == null) {
                    Long created = Long.valueOf(userId);
                    if (table.compareAndSet(slot, null, created)) {
                        return created;
                    }
                    existing = table.get(slot);
                    if (existing != null && existing.longValue() == userId) {
                        return existing;
                    }
                } else if (existing.longValue() == userId) {
                    return existing;
                }
                slot = (slot + 1) & MASK;
            }
            return Long.valueOf(userId);
        }

        private static int mix(long key) {
            long h = key * 0x9E3779B97F4A7C15L;
            return (int) (h ^ (h >>> 32));
        }
    }

    /** 无本地持久化资源；保留生命周期入口以兼容调用方，队列消息的持久化由 WAL 模块负责。 */
    @Override
    public void close() {
    }
}
