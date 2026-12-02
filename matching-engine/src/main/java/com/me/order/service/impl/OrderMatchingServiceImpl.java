package com.me.order.service.impl;

import com.me.account.dto.TradeSettlementCommand;
import com.me.matching.dto.CancelResult;
import com.me.matching.dto.MatchResult;
import com.me.matching.entity.Trade;
import com.me.matching.service.MatchingEngine;
import com.me.order.dto.OrderCancelBeginResult;
import com.me.order.dto.OrderCancelContext;
import com.me.order.dto.OrderCancelMatchResult;
import com.me.order.dto.OrderMatchResult;
import com.me.order.dto.OrderTradeApplyResult;
import com.me.order.service.OrderMatchingService;
import com.me.order.service.OrderOutputCollector;
import com.me.order.service.OrderService;
import com.me.shared.event.MatchPairEvent;
import com.me.shared.event.TradeEvent;
import com.me.shared.order.OrderCancelEvent;
import com.me.shared.order.OrderHistoryEvent;
import com.me.shared.order.OrderPlacedEvent;
import com.me.shared.time.CachedClock;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

/**
 * 委托侧撮合编排实现：进程内撮合 → 成交清算 → 生成撮合对/结算输出。
 *
 * <p><b>调用约束</b>：下单由 Aeron 冻结回执 poller 调用，撤单由
 * {@code OrderCancelListener} 调用；两个入口可能并发。调用方必须已持有对应 symbol 的
 * 委托批次锁：同一 symbol 的撮合、成交清算、撤单与“撤单中”标记串行；不同 symbol 的
 * 撮合以各自 {@link MatchingEngine} 的 OrderBook 实例为锁并行。
 *
 * <p><b>演示版重投语义</b>：不做撮合结果缓存/重放。Kafka 事务正常提交时输出与 offset
 * 原子提交；只有本次 {@code ACCEPTED → PAID} 的委托会交给 {@link MatchingEngine#place}，
 * 重复冻结成功回执由委托状态机忽略。事务回滚后的重投可能丢失上一次未提交的输出——
 * 演示版接受该取舍，后续会补备份消息与内存状态恢复。
 *
 * <p>不要给本类加 {@code @Transactional}：Kafka 事务由监听容器管理，Spring 的 JDBC 事务注解
 * 只会增加语义歧义。
 */
@Service
public class OrderMatchingServiceImpl implements OrderMatchingService {

    private static final Logger log = LoggerFactory.getLogger(OrderMatchingServiceImpl.class);

    private final MatchingEngine matchingEngine;
    private final OrderService orderService;
    public OrderMatchingServiceImpl(MatchingEngine matchingEngine, OrderService orderService) {
        this.matchingEngine = matchingEngine;
        this.orderService = orderService;
    }

    @Override
    public List<MatchResult> matchBatch(List<OrderPlacedEvent> orders) {
        if (orders == null || orders.isEmpty()) {
            return List.of();
        }
        List<MatchResult> results = new ArrayList<>(orders.size());
        // 同一批委托属于同一 symbol，且调用方已持有该 symbol 的批次锁；订单簿内部
        // 以 OrderBook 实例为锁，不同 symbol 的撮合可以并行。
        for (OrderPlacedEvent order : orders) {
            boolean cancelPending = orderService.isCancelPending(order.orderId(), order.symbol());
            if (cancelPending) {
                log.warn("matching skipped, order is being canceled: orderId={}, symbol={}",
                        order.orderId(), order.symbol());
                results.add(MatchResult.duplicate(order.orderId(), order.quantity()));
                continue;
            }
            results.add(matchingEngine.place(order));
        }
        return results;
    }

    @Override
    public OrderMatchResult clear(OrderPlacedEvent order, MatchResult result) {
        if (order == null || result == null || result.duplicate()) {
            return OrderMatchResult.duplicateIgnored(order == null ? 0L : order.orderId());
        }
        OrderOutputCollector collector = new OrderOutputCollector();
        buildOutputs(order, result, CachedClock.now(), collector);
        List<MatchPairEvent> matchPairs = new ArrayList<>();
        for (List<MatchPairEvent> events : collector.matchPairsBySymbol().values()) {
            matchPairs.addAll(events);
        }
        return OrderMatchResult.matched(order.orderId(), matchPairs,
                collector.settlementCommands(), collector.historyEvents());
    }

    @Override
    public boolean clearInto(OrderPlacedEvent order, MatchResult result,
                             OrderOutputCollector collector) {
        if (order == null || result == null || result.duplicate()) {
            return false;
        }
        buildOutputs(order, result, CachedClock.now(), collector);
        return true;
    }

    @Override
    public List<OrderCancelMatchResult> cancel(List<OrderCancelContext> contexts) {
        if (contexts == null || contexts.isEmpty()) {
            return List.of();
        }
        List<OrderCancelMatchResult> results = new ArrayList<>(contexts.size());
        // 调用方已持有本批涉及 symbol 的批次锁；订单簿以 OrderBook 实例为锁，
        // 不同 symbol 的撤单与撮合可以并行。
        for (OrderCancelContext context : contexts) {
            CancelResult engineResult = matchingEngine.cancel(new OrderCancelEvent(
                    context.orderId(), context.symbol(), context.side(),
                    context.type(), context.price()));
            OrderCancelBeginResult beginResult = orderService.beginCancel(context);
            results.add(new OrderCancelMatchResult(context, engineResult,
                    beginResult.accepted(), beginResult.reason()));
        }
        return results;
    }

    private void buildOutputs(OrderPlacedEvent order, MatchResult result, Instant executedAt,
                              OrderOutputCollector collector) {

        for (Trade trade : result.trades()) {
            collector.addMatchPair(trade.symbol(), toMatchPair(trade, executedAt));
            TradeEvent tradeEvent = toTradeEvent(trade, executedAt);
            OrderTradeApplyResult cleared = orderService.onTrade(tradeEvent);
            collector.addSettlements(cleared.settlementCommands());
            collector.addHistory(cleared.historyEvents());
        }

        // 撮合引擎关闭的挂单（剩余金额恒为 0）：按终态收尾并退回未使用冻结。
        // 关闭的挂单都来自 taker 所在的订单簿，交易对与 order 相同。
        for (long closedOrderId : result.closedOrderIds()) {
            OrderTradeApplyResult completed = orderService.complete(closedOrderId, order.symbol());
            collector.addSettlements(completed.settlementCommands());
            collector.addHistory(completed.historyEvents());
        }

        // taker 剩余没有挂单（市价单 IOC 或限价单粉尘）：按终态收尾并退回未使用冻结。
        // 若最后一笔成交已使委托全部成交，onTrade 已携带退款腿，complete 返回空结果。
        if (result.remainingQuantity() > 0 && !result.remainingRested()) {
            OrderTradeApplyResult completed = orderService.complete(order.orderId(),
                    order.symbol());
            collector.addSettlements(completed.settlementCommands());
            collector.addHistory(completed.historyEvents());
        }
    }

    private static MatchPairEvent toMatchPair(Trade trade, Instant executedAt) {
        return new MatchPairEvent(
                trade.tradeId(),
                trade.symbol(),
                trade.takerOrderId(),
                trade.makerOrderId(),
                trade.takerUserId(),
                trade.makerUserId(),
                trade.takerSide(),
                trade.price(),
                trade.quantity(),
                trade.amount(),
                executedAt);
    }

    private static TradeEvent toTradeEvent(Trade trade, Instant executedAt) {
        return new TradeEvent(
                trade.tradeId(),
                trade.symbol(),
                trade.takerOrderId(),
                trade.makerOrderId(),
                trade.takerUserId(),
                trade.makerUserId(),
                trade.takerSide(),
                trade.price(),
                trade.quantity(),
                trade.amount(),
                executedAt);
    }
}
