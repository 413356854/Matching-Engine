package com.exchange.order.entrust;

import com.exchange.common.api.OrderRequest;
import com.exchange.common.api.OrderResult;
import com.exchange.common.api.TradeFill;
import com.exchange.common.metrics.CoreMetrics;
import com.exchange.common.market.OrderStatus;
import com.exchange.common.market.RejectReason;
import com.exchange.common.market.Side;
import com.exchange.order.matching.engine.MatchingEngine;
import com.exchange.order.matching.engine.TradeSink;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * Order (entrust) service: freeze -> matching (same process) -> settle -> report.
 * Single-writer: all calls must be made from one service thread.
 */
public final class OrderService implements TradeSink {

    public record EngineSpec(int orderCapacity, int levelCapacity) {
    }

    private static final class OrderRecord {
        long orderId;
        long accountId;
        int symbolId;
        byte side;
        long price;
        long quantity;
        long filledQuantity;
        byte status;
    }

    private final AccountClient account;
    private final Map<Integer, MatchingEngine> engines = new HashMap<>();
    private final Map<Long, OrderRecord> orders = new HashMap<>();
    private final Map<Long, OrderResult> results = new HashMap<>();
    private List<TradeFill> currentTrades;
    private boolean settlementFailed;

    public OrderService(AccountClient account, Map<Integer, EngineSpec> engineSpecs) {
        this.account = account;
        for (Map.Entry<Integer, EngineSpec> entry : engineSpecs.entrySet()) {
            EngineSpec spec = entry.getValue();
            engines.put(
                    entry.getKey(),
                    new MatchingEngine(
                            entry.getKey(), spec.orderCapacity(), spec.levelCapacity(), this));
        }
    }

    /** Idempotent submit: duplicate orderId returns the previously produced result unchanged. */
    public OrderResult submit(OrderRequest request) {
        OrderResult existing = results.get(request.orderId());
        if (existing != null) {
            return existing;
        }
        CoreMetrics.orderSubmitted();
        if (request.orderId() <= 0L
                || request.accountId() <= 0L
                || request.price() <= 0L
                || request.quantity() <= 0L
                || request.orderType() != 0
                || (request.side() != Side.BUY.code() && request.side() != Side.SELL.code())) {
            return store(OrderResult.rejected(
                    request.orderId(), request.accountId(), request.symbolId(),
                    RejectReason.INVALID_ORDER.code()));
        }
        MatchingEngine engine = engines.get(request.symbolId());
        if (engine == null) {
            return store(OrderResult.rejected(
                    request.orderId(), request.accountId(), request.symbolId(),
                    RejectReason.INVALID_ORDER.code()));
        }

        long freezeId = request.orderId();
        byte freezeResult = account.freezeForOrder(
                request.accountId(),
                request.orderId(),
                freezeId,
                request.symbolId(),
                request.side(),
                request.price(),
                request.quantity());
        if (freezeResult != AccountClient.OK && freezeResult != AccountClient.DUPLICATE) {
            return store(OrderResult.rejected(
                    request.orderId(), request.accountId(), request.symbolId(),
                    accountRejectReason(freezeResult)));
        }

        OrderRecord record = new OrderRecord();
        record.orderId = request.orderId();
        record.accountId = request.accountId();
        record.symbolId = request.symbolId();
        record.side = request.side();
        record.price = request.price();
        record.quantity = request.quantity();
        record.status = OrderStatus.NEW.code();
        orders.put(record.orderId, record);

        currentTrades = new ArrayList<>();
        settlementFailed = false;
        byte submitResult = engine.submitLimit(
                request.orderId(),
                request.accountId(),
                request.price(),
                request.quantity(),
                request.side());
        if (submitResult != MatchingEngine.SUBMIT_ACCEPTED) {
            orders.remove(record.orderId);
            account.releaseOrder(request.accountId(), request.orderId());
            return store(OrderResult.rejected(
                    request.orderId(), request.accountId(), request.symbolId(),
                    submitRejectReason(submitResult)));
        }
        record.status = statusFor(record.filledQuantity, record.quantity);
        OrderResult result = new OrderResult(
                true,
                RejectReason.NONE.code(),
                record.orderId,
                record.accountId,
                record.symbolId,
                record.side,
                record.price,
                record.quantity,
                record.filledQuantity,
                record.quantity - record.filledQuantity,
                record.status,
                currentTrades);
        return store(result);
    }

    /** Cancels an order, releases remaining frozen funds and reports the terminal status. */
    public OrderResult cancel(long orderId, long accountId, int symbolId) {
        OrderRecord record = orders.get(orderId);
        if (record == null || record.accountId != accountId) {
            return OrderResult.rejected(orderId, accountId, symbolId, RejectReason.UNKNOWN_ORDER.code());
        }
        if (record.status == OrderStatus.CANCELED.code()) {
            return results.getOrDefault(
                    orderId,
                    OrderResult.rejected(orderId, accountId, symbolId, RejectReason.UNKNOWN_ORDER.code()));
        }
        MatchingEngine engine = engines.get(record.symbolId);
        byte cancelResult = engine.cancel(orderId);
        if (cancelResult != MatchingEngine.CANCEL_ACCEPTED) {
            return OrderResult.rejected(orderId, accountId, symbolId, RejectReason.UNKNOWN_ORDER.code());
        }
        account.releaseOrder(accountId, orderId);
        record.status = OrderStatus.CANCELED.code();
        OrderResult result = new OrderResult(
                true,
                RejectReason.NONE.code(),
                record.orderId,
                record.accountId,
                record.symbolId,
                record.side,
                record.price,
                record.quantity,
                record.filledQuantity,
                record.quantity - record.filledQuantity,
                record.status,
                List.of());
        return store(result);
    }

    /** Timeout compensation path. */
    public OrderResult expire(long orderId, long accountId, int symbolId) {
        return cancel(orderId, accountId, symbolId);
    }

    /** Modify is not part of the phase-5 MVP and is rejected explicitly. */
    public OrderResult modify(long orderId, long accountId, int symbolId) {
        return OrderResult.rejected(orderId, accountId, symbolId, RejectReason.INVALID_ORDER.code());
    }

    @Override
    public void onTrade(
            long tradeId,
            int symbolId,
            long price,
            long quantity,
            long takerOrderId,
            long makerOrderId,
            byte takerSide) {
        CoreMetrics.matchingTrade();
        OrderRecord taker = orders.get(takerOrderId);
        OrderRecord maker = orders.get(makerOrderId);
        if (taker != null) {
            taker.filledQuantity += quantity;
            taker.status = statusFor(taker.filledQuantity, taker.quantity);
        }
        if (maker != null) {
            maker.filledQuantity += quantity;
            maker.status = statusFor(maker.filledQuantity, maker.quantity);
        }
        long takerAccountId = taker != null ? taker.accountId : 0L;
        long makerAccountId = maker != null ? maker.accountId : 0L;
        byte settleResult = account.settleTrade(
                tradeId,
                symbolId,
                takerOrderId,
                makerOrderId,
                takerAccountId,
                makerAccountId,
                price,
                quantity,
                takerSide);
        if (settleResult != AccountClient.OK && settleResult != AccountClient.DUPLICATE) {
            settlementFailed = true;
        }
        if (currentTrades != null) {
            currentTrades.add(new TradeFill(
                    tradeId, symbolId, price, quantity, takerOrderId, makerOrderId, takerSide));
        }
    }

    public boolean hasSettlementFailure() {
        return settlementFailed;
    }

    private OrderResult store(OrderResult result) {
        results.put(result.orderId(), result);
        return result;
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
        return switch (accountResult) {
            case AccountClient.INSUFFICIENT_FUNDS, AccountClient.INSUFFICIENT_FROZEN ->
                    RejectReason.INSUFFICIENT_FUNDS.code();
            case AccountClient.DUPLICATE -> RejectReason.DUPLICATE_ORDER.code();
            case AccountClient.CAPACITY -> RejectReason.QUEUE_FULL.code();
            default -> RejectReason.INVALID_ORDER.code();
        };
    }

    private static byte submitRejectReason(byte submitResult) {
        return switch (submitResult) {
            case MatchingEngine.SUBMIT_REJECTED_DUPLICATE -> RejectReason.DUPLICATE_ORDER.code();
            case MatchingEngine.SUBMIT_REJECTED_CAPACITY -> RejectReason.QUEUE_FULL.code();
            default -> RejectReason.INVALID_ORDER.code();
        };
    }
}