package com.me.order.service.impl;

import com.me.account.dto.FundsCommand;
import com.me.account.dto.TradeSettlementCommand;
import com.me.order.dto.OrderApplyResult;
import com.me.order.service.OrderConfigCache;
import com.me.order.service.ParsedSymbol;
import org.springframework.beans.factory.annotation.Autowired;
import com.me.order.dto.OrderCancelApplyResult;
import com.me.order.dto.OrderCancelBeginResult;
import com.me.order.dto.OrderCancelContext;
import com.me.order.dto.OrderCancelPrepareResult;
import com.me.order.dto.OrderFreezeApplyResult;
import com.me.order.dto.OrderLookupRecord;
import com.me.order.dto.OrderSnapshot;
import com.me.order.dto.OrderStateSnapshot;
import com.me.order.dto.OrderTradeApplyResult;
import com.me.order.service.OrderService;
import com.me.order.vo.OrderView;
import com.me.shared.event.FundsLogType;
import com.me.shared.event.OrderFreezeResultEvent;
import com.me.shared.event.TradeEvent;
import com.me.shared.money.Amounts;
import com.me.shared.order.OrderCommand;
import com.me.shared.order.OrderHistoryEvent;
import com.me.shared.order.OrderPlacedEvent;
import com.me.shared.order.OrderRequestLimits;
import com.me.shared.order.OrderSide;
import com.me.shared.order.OrderStatus;
import com.me.shared.time.CachedClock;
import com.me.shared.order.OrderType;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Stream;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

/**
 * 内存委托实现：保存委托 → 发出冻结命令 → 处理冻结回执 → 已支付 / 已拒绝。
 *
 * <p>下单命令只由 {@code OrderCommandListener} 从 Kafka {@code me.order.commands-batch} 消费后
 * 调用 {@link #apply(com.me.shared.order.OrderCommand)}，Kafka 是唯一的下单入口。
 *
 * <p>委托按交易对分片保存在 {@link ConcurrentHashMap} 中（{@code symbol → orderId → Order}），
 * 不落库；终态委托在历史事件发布后从内存移除（按 requestId 查询回退到 QuestDB 历史委托）；
 * 冻结失败的委托直接从内存移除，不保留拒绝记录。进程重启后未恢复的委托丢失。
 *
 * <p><b>命令投递语义</b>：{@code me.order.commands-batch} 只由应用内部的
 * {@code OrderCommandBatchPublisher} 写入（幂等 producer，不重发），消费端把输出与
 * 输入 offset 放在同一个 Kafka 事务提交，失败即 fatal，因此生产链路不会把同一条命令
 * 处理两次；{@code orderId} 由下单入口统一生成且每单唯一，本类不做 orderId 重复校验。
 *
 * <p><b>冻结金额</b>：限价买单按 {@code ceil(price × quantity)} 冻结计价币；市价买入冻结前端提交的
 * 计价币预算 {@code amount}（参考价 × 1.05 × 数量），撮合完成后未用完的部分退回；卖单冻结
 * 基础币 {@code quantity}。
 *
 * <p><b>状态机</b>：{@code ACCEPTED}（已保存，等待冻结）
 * → {@code PAID}（冻结成功，交给进程内撮合）；冻结失败时委托直接从内存移除。
 * 之后进入 {@code PARTIALLY_FILLED} / {@code FILLED}（成交清算）。
 * {@code PARTIALLY_FILLED} 在 {@code finalAt == null} 时表示仍在进行中（委托还挂在
 * 订单簿中），{@code finalAt != null} 时表示终态：剩余部分已撤销并退款（市价单 IOC
 * 收尾、限价单部分成交后撤单）。没有任何成交的撤单/市价单收尾进入 {@code CANCELED}。
 * 状态每推进一次 {@code seq} 加 1。
 *
 * <p><b>成交清算</b>：{@code OrderMatchingService} 在冻结回执监听线程中同步调用
 * {@link #onTrade(TradeEvent)}；taker / maker 两笔委托同时推进成交进度，并生成一条包含买方、
 * 卖方全部扣账 / 到账资金腿的 {@link TradeSettlementCommand}，交给账户模块一次性结清。
 */
@Service
public class OrderServiceImpl implements OrderService {

    private static final Logger log = LoggerFactory.getLogger(OrderServiceImpl.class);

    /** 单次当前委托查询最多返回的记录数。 */
    private static final int MAX_OPEN_ORDERS = 200;

    /** 交易对 → (orderId → 委托)；不同交易对的委托更新互不共享分片。 */
    private final ConcurrentHashMap<String, ConcurrentHashMap<Long, Order>> orders =
            new ConcurrentHashMap<>();

    /** 交易对分片 key：去空白并大写；写入与查询使用同一约定。 */
    private static String symbolKey(String symbol) {
        return symbol == null ? "" : symbol.strip().toUpperCase(Locale.ROOT);
    }

    /** 返回交易对对应的内存委托分片；该交易对从未有委托时返回 {@code null}。 */
    private ConcurrentHashMap<Long, Order> ordersOf(String symbol) {
        return orders.get(symbolKey(symbol));
    }

    /**
     * 成交结算 requestId 生成器：演示版用当前毫秒时间戳起步的进程内计数器，避免每笔成交
     * 做「前缀 + 两个 long + 冒号」的字符串拼接。后续会随内存状态一起持久化/恢复；
     * 当前进程重启会重置，跨实例也不保证唯一。
     */
    private final AtomicLong tradeSettlementIdGenerator =
            new AtomicLong(System.currentTimeMillis());

    /** 上线交易对缓存：启动时已解析出 base/quote，热路径不再逐单 parse。 */
    private final OrderConfigCache configCache;

    /** 测试 / 独立使用：没有配置缓存时回退到逐次解析。 */
    public OrderServiceImpl() {
        this(null);
    }

    @Autowired
    public OrderServiceImpl(OrderConfigCache configCache) {
        this.configCache = configCache;
    }

    @Override
    public OrderApplyResult apply(OrderCommand command) {
        return applyInternal(command);
    }

    private OrderApplyResult applyInternal(OrderCommand command) {
        String invalidReason = validate(command);
        if (invalidReason != null) {
            return OrderApplyResult.rejected(invalidReason);
        }

        ParsedSymbol pair = parsedSymbol(command.symbol());

        long freezeAmount;
        String freezeCurrency;
        try {
            if (command.side() == OrderSide.SELL) {
                freezeAmount = command.quantity();
            } else if (command.type() == OrderType.MARKET) {
                // 市价买入冻结前端算好的计价币预算；撮合按实际卖价消耗，余量退回。
                freezeAmount = command.amount();
            } else {
                // 限价买冻结按 ceil：冻结金额不小于精确金额，多笔 floor 成交一定不会超过冻结。
                freezeAmount = Amounts.ceilAmount(command.price(), command.quantity(),
                        command.priceScale(), command.baseRawScale(), command.quoteRawScale());
            }
            freezeCurrency = command.side() == OrderSide.BUY ? pair.quote() : pair.base();
        } catch (ArithmeticException | IllegalArgumentException e) {
            return OrderApplyResult.rejected("AMOUNT_OVERFLOW");
        }

        Order order = new Order(
                command.requestId(),
                command.orderId(),
                command.userId(),
                command.symbol(),
                command.side(),
                command.type(),
                command.price(),
                command.quantity(),
                freezeCurrency,
                freezeAmount,
                0L,
                0L,
                OrderStatus.ACCEPTED,
                1L,
                CachedClock.now(),
                null,
                command.priceScale(),
                command.baseRawScale(),
                command.quoteRawScale(),
                false);

        // orderId 由下单入口统一生成，每单唯一；这里不做重复校验。
        orders.computeIfAbsent(symbolKey(order.symbol()),
                ignored -> new ConcurrentHashMap<>()).put(order.orderId(), order);

        return successOf(order);
    }

    @Override
    public OrderLookupRecord findByRequestId(long userId, String requestId) {
        if (userId <= 0) {
            return null;
        }
        String normalizedRequestId = normalizeRequestId(requestId);
        if (normalizedRequestId == null) {
            return null;
        }
        // 只扫描当前内存中的在途委托；终态 / 冻结失败委托已移除，由调用方回退历史查询。
        for (ConcurrentHashMap<Long, Order> byOrderId : orders.values()) {
            for (Order order : byOrderId.values()) {
                if (order.userId() == userId
                        && normalizedRequestId.equals(normalizeRequestId(order.requestId()))) {
                    return order.toLookupRecord();
                }
            }
        }
        return null;
    }

    private static String normalizeRequestId(String requestId) {
        if (requestId == null) {
            return null;
        }
        String normalized = requestId.strip();
        return normalized.isEmpty() ? null : normalized;
    }

    @Override
    public OrderFreezeApplyResult onFreezeResult(OrderFreezeResultEvent event, String symbol) {
        if (event == null || event.orderId() <= 0) {
            return OrderFreezeApplyResult.ignored("ORDER_ID_INVALID");
        }

        ConcurrentHashMap<Long, Order> byOrderId = ordersOf(symbol);
        if (byOrderId == null) {
            log.warn("freeze result for unknown order ignored: orderId={}, requestId={}, "
                    + "success={}", event.orderId(), event.requestId(), event.success());
            return OrderFreezeApplyResult.ignored("ORDER_NOT_FOUND");
        }

        AtomicReference<OrderFreezeApplyResult> resultRef = new AtomicReference<>();
        byOrderId.computeIfPresent(event.orderId(), (orderId, order) -> {
            if (!freezeRequestId(orderId).equals(event.requestId())) {
                resultRef.set(OrderFreezeApplyResult.ignored("FREEZE_REQUEST_MISMATCH"));
                return order;
            }

            if (!event.success()) {
                String reason = event.reason() == null ? "FREEZE_REJECTED" : event.reason();
                if (order.status() == OrderStatus.ACCEPTED) {
                    resultRef.set(OrderFreezeApplyResult.rejected(reason));
                    // 冻结失败不保留委托：直接从内存移除。
                    return null;
                }
                // 只有 ACCEPTED 可以被冻结失败拒绝；其余状态说明回执重复或乱序，忽略。
                resultRef.set(OrderFreezeApplyResult.ignored("ORDER_STATUS_" + order.status()));
                return order;
            }

            if (order.status() == OrderStatus.ACCEPTED) {
                Order paid = order.withStatus(OrderStatus.PAID);
                resultRef.set(OrderFreezeApplyResult.placed(paid.toPlacedEvent()));
                return paid;
            }

            // 成功回执只对 ACCEPTED → PAID 生效一次；已支付/已成交时的重复回执忽略，
            // 不再交给撮合引擎，避免同一委托被二次撮合。
            resultRef.set(OrderFreezeApplyResult.ignored("ORDER_STATUS_" + order.status()));
            return order;
        });

        OrderFreezeApplyResult result = resultRef.get();
        if (result == null) {
            log.warn("freeze result for unknown order ignored: orderId={}, requestId={}, success={}",
                    event.orderId(), event.requestId(), event.success());
            return OrderFreezeApplyResult.ignored("ORDER_NOT_FOUND");
        }
        return result;
    }

    @Override
    public OrderTradeApplyResult onTrade(TradeEvent trade) {
        // 成交由进程内撮合产生，双方委托必然存在、属于该交易对且处于可成交状态；
        // 撮合、清算与撤单共用 orderLock，这里不为不可达的状态漂移保留失败分支。
        Order takerOrder = fillOrder(trade.takerOrderId(), trade);
        Order makerOrder = fillOrder(trade.makerOrderId(), trade);

        List<OrderHistoryEvent> historyEvents = new ArrayList<>(2);
        if (takerOrder.status() == OrderStatus.FILLED) {
            historyEvents.add(takerOrder.toHistoryEvent());
        }
        if (makerOrder.status() == OrderStatus.FILLED) {
            historyEvents.add(makerOrder.toHistoryEvent());
        }

        boolean takerIsBuyer = trade.takerSide() == OrderSide.BUY;
        long buyerUserId = takerIsBuyer ? takerOrder.userId() : makerOrder.userId();
        long sellerUserId = takerIsBuyer ? makerOrder.userId() : takerOrder.userId();
        Order buyerOrder = takerIsBuyer ? takerOrder : makerOrder;
        ParsedSymbol pair = parsedSymbol(trade.symbol());

        // 清算拆成买方、卖方两条单用户命令，账户侧各自按 userId slot 取锁，
        // 不再依赖跨用户原子性（所有金额已在下单冻结阶段扣除）。
        List<TradeSettlementCommand.SettlementLeg> buyerLegs = new ArrayList<>(3);
        // 买方：冻结计价币扣账（支付），可用基础币入账（到账）。
        buyerLegs.add(new TradeSettlementCommand.SettlementLeg(
                buyerUserId, pair.quote(), FundsLogType.TRADE_SETTLE_OUT, trade.amount()));
        buyerLegs.add(new TradeSettlementCommand.SettlementLeg(
                buyerUserId, pair.base(), FundsLogType.TRADE_SETTLE_IN, trade.quantity()));
        List<TradeSettlementCommand.SettlementLeg> sellerLegs = new ArrayList<>(2);
        // 卖方：冻结基础币扣账（交付），可用计价币入账（到账）。
        sellerLegs.add(new TradeSettlementCommand.SettlementLeg(
                sellerUserId, pair.base(), FundsLogType.TRADE_SETTLE_OUT, trade.quantity()));
        sellerLegs.add(new TradeSettlementCommand.SettlementLeg(
                sellerUserId, pair.quote(), FundsLogType.TRADE_SETTLE_IN, trade.amount()));

        // 买单全部成交且成交价优于限价时，把多冻结的计价币释放回可用。
        long refund = buyerOrder.frozenAmount() - buyerOrder.settledQuoteAmount();
        if (buyerOrder.status() == OrderStatus.FILLED && refund > 0) {
            buyerLegs.add(new TradeSettlementCommand.SettlementLeg(
                    buyerUserId, buyerOrder.frozenCurrency(),
                    FundsLogType.ORDER_UNFREEZE, refund));
        }

        // 一个成交对生成两条单用户命令；每条命令独立取一个 requestId，
        // 唯一性由生成器保证，不再拼 -b/-s 后缀。计数器随内存状态持久化/恢复。
        long buyerSettlementId = tradeSettlementIdGenerator.getAndIncrement();
        long sellerSettlementId = tradeSettlementIdGenerator.getAndIncrement();
        TradeSettlementCommand buyerCommand = new TradeSettlementCommand(
                Long.toString(buyerSettlementId),
                trade.tradeId(),
                trade.symbol(),
                trade.takerOrderId(),
                trade.makerOrderId(),
                buyerLegs);
        TradeSettlementCommand sellerCommand = new TradeSettlementCommand(
                Long.toString(sellerSettlementId),
                trade.tradeId(),
                trade.symbol(),
                trade.takerOrderId(),
                trade.makerOrderId(),
                sellerLegs);

        return OrderTradeApplyResult.of(
                List.of(buyerCommand, sellerCommand), historyEvents);
    }

    /**
     * 通用终态收尾：撮合引擎关闭的挂单、未挂单的 taker、市价单 IOC 收尾都走这里。
     *
     * <p>订单自审未使用冻结：买单按 {@code frozenAmount - settledQuoteAmount}、
     * 卖单按 {@code quantity - filledQuantity} 退回剩余冻结。有成交量时保持
     * {@code PARTIALLY_FILLED} 并固定 {@code finalAt} 进入终态，完全没有成交才进入
     * {@code CANCELED}。
     */
    @Override
    public OrderTradeApplyResult complete(long orderId, String symbol) {
        ConcurrentHashMap<Long, Order> byOrderId = ordersOf(symbol);
        if (byOrderId == null) {
            return OrderTradeApplyResult.empty();
        }
        AtomicReference<OrderTradeApplyResult> resultRef = new AtomicReference<>();
        byOrderId.compute(orderId, (id, order) -> {
            if (order == null) {
                resultRef.set(OrderTradeApplyResult.empty());
                return null;
            }
            if (order.status() == OrderStatus.FILLED
                    || order.status() == OrderStatus.CANCELED
                    || order.finalAt() != null) {
                // 最后一笔成交已把委托推进为 FILLED（买方结算命令已携带退款腿），
                // 或委托已经收尾进入终态（含部分成交终态），这里不能再产生退款。
                resultRef.set(OrderTradeApplyResult.empty());
                return order;
            }
            if (order.status() != OrderStatus.PAID
                    && order.status() != OrderStatus.PARTIALLY_FILLED) {
                // ACCEPTED 等未支付状态没有冻结资金，不能在这里收尾。
                resultRef.set(OrderTradeApplyResult.empty());
                return order;
            }

            long consumed = order.side() == OrderSide.BUY
                    ? order.settledQuoteAmount()
                    : order.filledQuantity();
            long refund = order.frozenAmount() - consumed;
            if (refund < 0) {
                log.warn("order completion refund negative, clamp to zero: orderId={}, "
                        + "frozen={}, consumed={}", orderId, order.frozenAmount(), consumed);
                refund = 0L;
            }

            // 有成交量时保持 PARTIALLY_FILLED 并固定 finalAt 进入终态；完全没有成交才进入 CANCELED。
            Order completed = order.filledQuantity() > 0
                    ? order.withTerminalStatus(OrderStatus.PARTIALLY_FILLED)
                    : order.withStatus(OrderStatus.CANCELED);
            OrderHistoryEvent historyEvent = completed.toHistoryEvent();
            if (refund == 0) {
                resultRef.set(OrderTradeApplyResult.of(List.of(), List.of(historyEvent)));
                return completed;
            }

            long settlementId = tradeSettlementIdGenerator.getAndIncrement();
            TradeSettlementCommand refundCommand = new TradeSettlementCommand(
                    Long.toString(settlementId),
                    0L,
                    order.symbol(),
                    order.orderId(),
                    0L,
                    List.of(new TradeSettlementCommand.SettlementLeg(
                            order.userId(), order.frozenCurrency(),
                            FundsLogType.ORDER_UNFREEZE, refund)));
            resultRef.set(OrderTradeApplyResult.of(
                    List.of(refundCommand), List.of(historyEvent)));
            return completed;
        });
        return resultRef.get();
    }

    @Override
    public OrderCancelPrepareResult prepareCancel(long orderId, long userId, String symbol) {
        if (orderId <= 0) {
            return OrderCancelPrepareResult.rejected("ORDER_ID_INVALID");
        }
        if (userId <= 0) {
            return OrderCancelPrepareResult.rejected("USER_ID_INVALID");
        }
        if (symbol == null || symbol.isBlank()) {
            return OrderCancelPrepareResult.rejected("SYMBOL_REQUIRED");
        }
        String normalizedSymbol = symbol.strip().toUpperCase(Locale.ROOT);
        ConcurrentHashMap<Long, Order> byOrderId = orders.get(normalizedSymbol);
        Order order = byOrderId == null ? null : byOrderId.get(orderId);
        if (order == null) {
            return OrderCancelPrepareResult.rejected("ORDER_NOT_FOUND");
        }
        if (!order.symbol().equals(normalizedSymbol)) {
            return OrderCancelPrepareResult.rejected("SYMBOL_MISMATCH");
        }
        if (order.userId() != userId) {
            return OrderCancelPrepareResult.rejected("USER_MISMATCH");
        }
        return switch (order.status()) {
            case PAID -> OrderCancelPrepareResult.ready(cancelContext(order));
            // 部分成交只有在 finalAt == null（仍在簿中）时可撤；已收尾的部分成交是终态。
            case PARTIALLY_FILLED -> order.finalAt() == null
                    ? OrderCancelPrepareResult.ready(cancelContext(order))
                    : OrderCancelPrepareResult.rejected("ORDER_ALREADY_COMPLETED");
            // 已受理但冻结回执未到：此时撤销会与回执竞争，拒绝并让调用方稍后重试。
            case ACCEPTED -> OrderCancelPrepareResult.rejected("ORDER_NOT_PAID_YET");
            case CANCELED -> OrderCancelPrepareResult.rejected("ORDER_ALREADY_CANCELED");
            case FILLED -> OrderCancelPrepareResult.rejected("ORDER_ALREADY_FILLED");
            case REJECTED -> OrderCancelPrepareResult.rejected("ORDER_REJECTED");
        };
    }

    private static OrderCancelContext cancelContext(Order order) {
        return new OrderCancelContext(
                order.orderId(), order.userId(), order.symbol(), order.side(), order.type(),
                order.price(), order.status(), order.quantity(), order.filledQuantity(),
                order.frozenCurrency(), order.frozenAmount(), order.settledQuoteAmount());
    }

    @Override
    public OrderCancelBeginResult beginCancel(OrderCancelContext context) {
        if (context == null || context.orderId() <= 0) {
            return OrderCancelBeginResult.rejected("CANCEL_CONTEXT_INVALID");
        }
        ConcurrentHashMap<Long, Order> byOrderId = ordersOf(context.symbol());
        if (byOrderId == null) {
            return OrderCancelBeginResult.rejected("ORDER_NOT_FOUND");
        }
        AtomicReference<OrderCancelBeginResult> resultRef = new AtomicReference<>();
        byOrderId.computeIfPresent(context.orderId(), (orderId, order) -> {
            if (!order.symbol().equals(context.symbol())) {
                resultRef.set(OrderCancelBeginResult.rejected("SYMBOL_MISMATCH"));
                return order;
            }
            if (order.cancelRequested()) {
                // 同一撤单命令重试 / 批内重复：标记已存在，继续交给更新阶段（幂等）。
                resultRef.set(OrderCancelBeginResult.allowed());
                return order;
            }
            if (!isCancelable(order)) {
                resultRef.set(OrderCancelBeginResult.rejected(
                        "ORDER_STATUS_" + order.status()));
                return order;
            }
            resultRef.set(OrderCancelBeginResult.allowed());
            return order.withCancelRequested();
        });
        OrderCancelBeginResult result = resultRef.get();
        return result == null
                ? OrderCancelBeginResult.rejected("ORDER_NOT_FOUND")
                : result;
    }

    @Override
    public boolean isCancelPending(long orderId, String symbol) {
        ConcurrentHashMap<Long, Order> byOrderId = ordersOf(symbol);
        Order order = byOrderId == null ? null : byOrderId.get(orderId);
        return order != null && order.cancelRequested();
    }

    @Override
    public OrderCancelApplyResult applyCancel(OrderCancelContext context) {
        if (context == null || context.orderId() <= 0) {
            return OrderCancelApplyResult.ignored("CANCEL_CONTEXT_INVALID");
        }
        ConcurrentHashMap<Long, Order> byOrderId = ordersOf(context.symbol());
        if (byOrderId == null) {
            return OrderCancelApplyResult.ignored("ORDER_NOT_FOUND");
        }
        AtomicReference<OrderCancelApplyResult> resultRef = new AtomicReference<>();
        byOrderId.computeIfPresent(context.orderId(), (orderId, order) -> {
            if (!order.symbol().equals(context.symbol())) {
                resultRef.set(OrderCancelApplyResult.ignored("SYMBOL_MISMATCH"));
                return order;
            }
            if (!isCancelable(order)) {
                // 撤单准备后可能被成交清算、IOC 收尾或另一条撤单命令抢先推进；不重复解冻。
                resultRef.set(OrderCancelApplyResult.ignored("ORDER_STATUS_" + order.status()));
                return order;
            }

            // 买单冻结计价币，已成交部分按 settledQuoteAmount 扣减；卖单冻结基础币，
            // 已成交部分按 filledQuantity 扣减。剩余冻结在撤单时全部退回可用。
            long consumed = order.side() == OrderSide.BUY
                    ? order.settledQuoteAmount()
                    : order.filledQuantity();
            long refund = order.frozenAmount() - consumed;
            if (refund < 0) {
                log.warn("cancel refund negative, clamp to zero: orderId={}, frozen={}, consumed={}",
                        orderId, order.frozenAmount(), consumed);
                refund = 0L;
            }

            // 有成交量的委托以 PARTIALLY_FILLED 终态结束，完全没有成交才进入 CANCELED。
            Order completed = order.filledQuantity() > 0
                    ? order.withTerminalStatus(OrderStatus.PARTIALLY_FILLED)
                    : order.withStatus(OrderStatus.CANCELED);
            OrderHistoryEvent historyEvent = completed.toHistoryEvent();
            if (refund == 0) {
                resultRef.set(OrderCancelApplyResult.canceled(
                        0L, List.of(), historyEvent));
                return completed;
            }

            long settlementId = tradeSettlementIdGenerator.getAndIncrement();
            TradeSettlementCommand command = new TradeSettlementCommand(
                    Long.toString(settlementId),
                    0L,
                    order.symbol(),
                    order.orderId(),
                    0L,
                    List.of(new TradeSettlementCommand.SettlementLeg(
                            order.userId(), order.frozenCurrency(),
                            FundsLogType.ORDER_UNFREEZE, refund)));
            resultRef.set(OrderCancelApplyResult.canceled(
                    refund, List.of(command), historyEvent));
            return completed;
        });
        OrderCancelApplyResult result = resultRef.get();
        return result == null ? OrderCancelApplyResult.ignored("ORDER_NOT_FOUND") : result;
    }

    @Override
    public void onHistoryPublished(List<OrderHistoryEvent> historyEvents) {
        if (historyEvents.isEmpty()) {
            return;
        }
        for (OrderHistoryEvent event : historyEvents) {
            ConcurrentHashMap<Long, Order> byOrderId = ordersOf(event.symbol());
            if (byOrderId != null) {
                byOrderId.remove(event.orderId());
            }
        }
    }

    private Order fillOrder(long orderId, TradeEvent trade) {
        ConcurrentHashMap<Long, Order> byOrderId = ordersOf(trade.symbol());
        if (byOrderId == null) {
            throw new IllegalStateException("order not found for fill: orderId=" + orderId);
        }
        return byOrderId.compute(orderId, (id, order) -> {
            if (order == null) {
                throw new IllegalStateException("order not found for fill: orderId=" + orderId);
            }
            return order.applyFill(trade.quantity(), trade.amount());
        });
    }

    @Override
    public OrderView view(long orderId) {
        for (ConcurrentHashMap<Long, Order> byOrderId : orders.values()) {
            Order order = byOrderId.get(orderId);
            if (order != null) {
                return order.toView();
            }
        }
        return null;
    }

    @Override
    public List<OrderView> openOrders(long userId, String symbol, int limit) {
        if (userId <= 0) {
            throw new IllegalArgumentException("userId must be positive: " + userId);
        }
        String normalizedSymbol = symbol == null || symbol.isBlank()
                ? null
                : symbol.strip().toUpperCase(Locale.ROOT);
        int safeLimit = Math.max(1, Math.min(limit, MAX_OPEN_ORDERS));
        Stream<Order> candidates;
        if (normalizedSymbol == null) {
            candidates = orders.values().stream()
                    .flatMap(byOrderId -> byOrderId.values().stream());
        } else {
            ConcurrentHashMap<Long, Order> byOrderId = orders.get(normalizedSymbol);
            if (byOrderId == null) {
                return List.of();
            }
            candidates = byOrderId.values().stream();
        }
        return candidates
                .filter(order -> order.userId() == userId)
                .filter(order -> normalizedSymbol == null
                        || order.symbol().equals(normalizedSymbol))
                .filter(OrderServiceImpl::isOpen)
                .sorted(Comparator.comparing(Order::createdAt)
                        .thenComparingLong(Order::orderId)
                        .reversed())
                .limit(safeLimit)
                .map(Order::toView)
                .toList();
    }

    /**
     * 委托是否仍在进行中：{@code PARTIALLY_FILLED} 只有在 {@code finalAt == null}
     * （仍在订单簿中等待成交）时才算未完成；已收尾的部分成交是终态。
     */
    private static boolean isOpen(Order order) {
        return order.status() == OrderStatus.ACCEPTED
                || order.status() == OrderStatus.PAID
                || (order.status() == OrderStatus.PARTIALLY_FILLED && order.finalAt() == null);
    }

    /** 可撤状态：PAID，或仍在进行中的部分成交（{@code finalAt == null}）。 */
    private static boolean isCancelable(Order order) {
        return order.status() == OrderStatus.PAID
                || (order.status() == OrderStatus.PARTIALLY_FILLED && order.finalAt() == null);
    }

    @Override
    public OrderStateSnapshot snapshotState() {
        List<OrderSnapshot> snapshots = new ArrayList<>();
        for (ConcurrentHashMap<Long, Order> byOrderId : orders.values()) {
            for (Order order : byOrderId.values()) {
                snapshots.add(order.toSnapshot());
            }
        }
        snapshots.sort(Comparator.comparingLong(OrderSnapshot::orderId));
        return new OrderStateSnapshot(List.copyOf(snapshots),
                tradeSettlementIdGenerator.get());
    }

    @Override
    public void restoreState(OrderStateSnapshot state) {
        if (state == null || state.orders() == null) {
            throw new IllegalArgumentException("snapshot order state must not be null");
        }
        if (state.tradeSettlementIdGenerator() < 1) {
            throw new IllegalArgumentException("snapshot tradeSettlementIdGenerator must be "
                    + "positive: " + state.tradeSettlementIdGenerator());
        }
        Map<String, ConcurrentHashMap<Long, Order>> restored = new HashMap<>();
        Set<Long> orderIds = new HashSet<>(state.orders().size() * 2);
        for (OrderSnapshot snapshot : state.orders()) {
            Order order = Order.fromSnapshot(snapshot);
            if (!orderIds.add(order.orderId())) {
                throw new IllegalArgumentException(
                        "duplicate snapshot orderId: " + order.orderId());
            }
            restored.computeIfAbsent(symbolKey(order.symbol()),
                    ignored -> new ConcurrentHashMap<>()).put(order.orderId(), order);
        }
        orders.clear();
        orders.putAll(restored);
        tradeSettlementIdGenerator.set(state.tradeSettlementIdGenerator());
    }

    /** 优先用启动时解析好的 symbol，测试没有缓存时回退到现场解析。 */
    private ParsedSymbol parsedSymbol(String symbol) {
        OrderConfigCache cache = configCache;
        if (cache != null) {
            return cache.parsedSymbol(symbol);
        }
        return ParsedSymbol.parse(symbol);
    }

    private OrderApplyResult successOf(Order order) {
        FundsCommand freezeCommand = order.status() == OrderStatus.ACCEPTED ? freezeCommand(order) : null;
        return OrderApplyResult.success(order.toView(), freezeCommand);
    }

    private FundsCommand freezeCommand(Order order) {
        return new FundsCommand(
                freezeRequestId(order.orderId()),
                order.userId(),
                order.frozenCurrency(),
                FundsLogType.ORDER_FREEZE,
                order.frozenAmount(),
                order.orderId(),
                order.symbol());
    }

    /** 冻结命令 requestId 直接用 orderId；账户模块不做 requestId 去重。 */
    private static String freezeRequestId(long orderId) {
        return Long.toString(orderId);
    }

    private String validate(OrderCommand command) {
        if (command == null) {
            return "COMMAND_IS_NULL";
        }
        if (command.requestId() == null || command.requestId().isBlank()) {
            return "REQUEST_ID_REQUIRED";
        }
        if (command.requestId().strip().length() > OrderRequestLimits.MAX_REQUEST_ID_LENGTH) {
            return "REQUEST_ID_INVALID";
        }
        if (command.orderId() <= 0) {
            return "ORDER_ID_INVALID";
        }
        if (command.userId() <= 0) {
            return "USER_ID_INVALID";
        }
        if (command.symbol() == null || command.symbol().isBlank()) {
            return "SYMBOL_REQUIRED";
        }
        if (parsedSymbol(command.symbol()) == null) {
            return "SYMBOL_INVALID";
        }
        if (command.side() == null) {
            return "SIDE_REQUIRED";
        }
        if (command.type() == null) {
            return "TYPE_REQUIRED";
        }
        if (command.price() < 0) {
            return "PRICE_INVALID";
        }
        if (command.type() == OrderType.LIMIT && command.price() == 0) {
            return "PRICE_REQUIRED_FOR_LIMIT";
        }
        if (command.type() == OrderType.MARKET && command.price() != 0) {
            return "PRICE_NOT_ALLOWED_FOR_MARKET";
        }
        if (command.quantity() <= 0) {
            return "QUANTITY_INVALID";
        }
        if (command.side() == OrderSide.BUY && command.type() == OrderType.MARKET) {
            if (command.amount() <= 0) {
                return "AMOUNT_REQUIRED_FOR_MARKET_BUY";
            }
        } else if (command.amount() != 0) {
            return "AMOUNT_NOT_ALLOWED";
        }
        return null;
    }

    private static final class Order {

        private final String requestId;
        private final long orderId;
        private final long userId;
        private final String symbol;
        private final OrderSide side;
        private final OrderType type;
        private final long price;
        private final long quantity;
        private final String frozenCurrency;
        private final long frozenAmount;
        /** 成交推进的字段；由 fill 在所属交易对分片 map 的 compute bin 锁内原地更新。 */
        private long filledQuantity;
        private long settledQuoteAmount;
        private OrderStatus status;
        private long seq;
        private final Instant createdAt;
        private Instant finalAt;
        private final int priceScale;
        private final int baseRawScale;
        private final int quoteRawScale;
        private final boolean cancelRequested;

        private Order(String requestId, long orderId, long userId, String symbol,
                      OrderSide side, OrderType type, long price, long quantity,
                      String frozenCurrency, long frozenAmount, long filledQuantity,
                      long settledQuoteAmount, OrderStatus status, long seq, Instant createdAt,
                      Instant finalAt, int priceScale, int baseRawScale, int quoteRawScale,
                      boolean cancelRequested) {
            this.requestId = requestId;
            this.orderId = orderId;
            this.userId = userId;
            this.symbol = symbol;
            this.side = side;
            this.type = type;
            this.price = price;
            this.quantity = quantity;
            this.frozenCurrency = frozenCurrency;
            this.frozenAmount = frozenAmount;
            this.filledQuantity = filledQuantity;
            this.settledQuoteAmount = settledQuoteAmount;
            this.status = status;
            this.seq = seq;
            this.createdAt = createdAt;
            this.finalAt = finalAt;
            this.priceScale = priceScale;
            this.baseRawScale = baseRawScale;
            this.quoteRawScale = quoteRawScale;
            this.cancelRequested = cancelRequested;
        }

        private String requestId() {
            return requestId;
        }

        private long orderId() {
            return orderId;
        }

        private long userId() {
            return userId;
        }

        private String symbol() {
            return symbol;
        }

        private OrderSide side() {
            return side;
        }

        private OrderType type() {
            return type;
        }

        private long price() {
            return price;
        }

        private long quantity() {
            return quantity;
        }

        private String frozenCurrency() {
            return frozenCurrency;
        }

        private long frozenAmount() {
            return frozenAmount;
        }

        private long filledQuantity() {
            return filledQuantity;
        }

        private long settledQuoteAmount() {
            return settledQuoteAmount;
        }

        private OrderStatus status() {
            return status;
        }

        private long seq() {
            return seq;
        }

        private Instant createdAt() {
            return createdAt;
        }

        private Instant finalAt() {
            return finalAt;
        }

        private int priceScale() {
            return priceScale;
        }

        private int baseRawScale() {
            return baseRawScale;
        }

        private int quoteRawScale() {
            return quoteRawScale;
        }

        private boolean cancelRequested() {
            return cancelRequested;
        }

        private Order withStatus(OrderStatus newStatus) {
            return new Order(requestId, orderId, userId, symbol, side, type, price, quantity,
                    frozenCurrency, frozenAmount, filledQuantity, settledQuoteAmount,
                    newStatus, seq + 1, createdAt, terminalTime(newStatus, finalAt),
                    priceScale, baseRawScale, quoteRawScale, cancelRequested);
        }

        /**
         * 推进为终态并固定 {@code finalAt}：用于有成交量的委托收尾（市价单 IOC 剩余撤销、
         * 部分成交后撤单）。状态保持 {@code PARTIALLY_FILLED}，以 {@code finalAt}
         * 与仍在进行中的部分成交区分。
         */
        private Order withTerminalStatus(OrderStatus newStatus) {
            Instant finalTime = finalAt != null ? finalAt : CachedClock.now();
            return new Order(requestId, orderId, userId, symbol, side, type, price, quantity,
                    frozenCurrency, frozenAmount, filledQuantity, settledQuoteAmount,
                    newStatus, seq + 1, createdAt, finalTime,
                    priceScale, baseRawScale, quoteRawScale, cancelRequested);
        }

        /**
         * 标记撤单开始：在引擎对象锁内原子设置，阻止后续撮合把委托重新挂回订单簿。
         * 该标记不改变对外可见状态与 seq，真正的 {@code CANCELED} 推进由
         * {@code applyCancel} 完成。
         */
        private Order withCancelRequested() {
            return new Order(requestId, orderId, userId, symbol, side, type, price, quantity,
                    frozenCurrency, frozenAmount, filledQuantity, settledQuoteAmount,
                    status, seq, createdAt, finalAt, priceScale, baseRawScale, quoteRawScale, true);
        }

        /**
         * 应用一笔成交：原地累加成交量；买单同时累计成交金额，用于全部成交后计算剩余冻结。
         *
         * <p>返回当前对象，由交易对分片 map 的 {@code compute} 在 bin 锁内更新，避免每笔成交都
         * 分配一个新的 Order；字段赋值前先算好全部新值，异常时保持原状态不变。
         */
        private Order applyFill(long tradeQuantity, long tradeAmount) {
            long filled = Math.addExact(filledQuantity, tradeQuantity);
            if (filled > quantity) {
                throw new IllegalStateException("trade overfills order: orderId=" + orderId
                        + ", filled=" + filled + ", quantity=" + quantity);
            }
            OrderStatus nextStatus = filled == quantity
                    ? OrderStatus.FILLED
                    : OrderStatus.PARTIALLY_FILLED;
            long nextSettledQuote = side == OrderSide.BUY
                    ? Math.addExact(settledQuoteAmount, tradeAmount)
                    : 0L;
            Instant nextFinalAt = terminalTime(nextStatus, finalAt);
            filledQuantity = filled;
            settledQuoteAmount = nextSettledQuote;
            status = nextStatus;
            seq = seq + 1;
            finalAt = nextFinalAt;
            return this;
        }

        private OrderView toView() {
            return new OrderView(
                    orderId, userId, symbol, side, type, price, quantity, filledQuantity,
                    frozenCurrency, frozenAmount, status, seq, createdAt);
        }

        private OrderLookupRecord toLookupRecord() {
            return new OrderLookupRecord(
                    orderId, requestId, userId, symbol, side, type, status, price, quantity,
                    filledQuantity, frozenCurrency, frozenAmount, priceScale, baseRawScale,
                    quoteRawScale, seq, createdAt, finalAt);
        }

        /**
         * 进入撤销 / 全部成交终态时固定 {@code finalAt}；进行中的部分成交、已支付等
         * 中间状态保持 {@code null}。部分成交后的终态由
         * {@link #withTerminalStatus(OrderStatus)} 固定 {@code finalAt}。
         * 固定时间戳让同一委托重复投递的历史事件在 QuestDB 中可去重。
         */
        private static Instant terminalTime(OrderStatus status, Instant current) {
            if (current != null) {
                return current;
            }
            return status == OrderStatus.CANCELED || status == OrderStatus.FILLED
                    ? CachedClock.now()
                    : null;
        }

        /** 终态委托的历史快照；由调用方保证 {@code finalAt} 非空。 */
        private OrderHistoryEvent toHistoryEvent() {
            return new OrderHistoryEvent(
                    orderId, requestId, userId, symbol, side, type, status, price, quantity,
                    filledQuantity, frozenCurrency, frozenAmount, priceScale, baseRawScale,
                    quoteRawScale, seq, createdAt, finalAt);
        }

        private OrderPlacedEvent toPlacedEvent() {
            return new OrderPlacedEvent(
                    orderId, userId, symbol, side, type, price, quantity,
                    frozenCurrency, frozenAmount, CachedClock.now(),
                    priceScale, baseRawScale, quoteRawScale);
        }

        private OrderSnapshot toSnapshot() {
            return new OrderSnapshot(
                    requestId, orderId, userId, symbol, side, type, price, quantity,
                    frozenCurrency, frozenAmount, filledQuantity, settledQuoteAmount,
                    status, seq, createdAt.toString(),
                    finalAt == null ? null : finalAt.toString(),
                    priceScale, baseRawScale, quoteRawScale, cancelRequested);
        }

        /** 从快照重建委托；只允许启动恢复阶段使用。 */
        private static Order fromSnapshot(OrderSnapshot snapshot) {
            if (snapshot == null) {
                throw new IllegalArgumentException("snapshot order must not be null");
            }
            if (snapshot.orderId() <= 0 || snapshot.userId() <= 0) {
                throw new IllegalArgumentException("invalid snapshot order id: " + snapshot);
            }
            if (snapshot.symbol() == null || snapshot.symbol().isBlank()
                    || snapshot.requestId() == null || snapshot.requestId().isBlank()
                    || snapshot.side() == null || snapshot.type() == null
                    || snapshot.status() == null) {
                throw new IllegalArgumentException("incomplete snapshot order: " + snapshot);
            }
            if (snapshot.quantity() <= 0
                    || snapshot.filledQuantity() < 0
                    || snapshot.filledQuantity() > snapshot.quantity()) {
                throw new IllegalArgumentException("invalid snapshot order quantity: " + snapshot);
            }
            Instant parsedCreatedAt;
            Instant parsedFinalAt = null;
            try {
                parsedCreatedAt = Instant.parse(snapshot.createdAt());
                if (snapshot.finalAt() != null) {
                    parsedFinalAt = Instant.parse(snapshot.finalAt());
                }
            } catch (RuntimeException e) {
                throw new IllegalArgumentException(
                        "invalid snapshot order timestamp: " + snapshot, e);
            }
            return new Order(
                    snapshot.requestId(),
                    snapshot.orderId(),
                    snapshot.userId(),
                    snapshot.symbol(),
                    snapshot.side(),
                    snapshot.type(),
                    snapshot.price(),
                    snapshot.quantity(),
                    snapshot.frozenCurrency(),
                    snapshot.frozenAmount(),
                    snapshot.filledQuantity(),
                    snapshot.settledQuoteAmount(),
                    snapshot.status(),
                    snapshot.seq(),
                    parsedCreatedAt,
                    parsedFinalAt,
                    snapshot.priceScale(),
                    snapshot.baseRawScale(),
                    snapshot.quoteRawScale(),
                    snapshot.cancelRequested());
        }
    }

}
