package com.exchange.common.history;

import java.util.ArrayList;
import java.util.List;

/**
 * 把一次 Order Slot 消息集执行期间产生的历史事件暂存为列表，消息集执行完后再通过
 * {@link HistorySink#onBatch(List)} 一次性交给 history 模块。
 *
 * <p>本类只在所属 Order Slot 的单线程上使用。{@link #flushBatch()} 必须由该线程在批次边界调用；
 * 对上游保持原 {@link HistorySink} 调用方式，对下游提供真正的批量接收格式。这里只负责缓冲和
 * 转交，不拥有底层 {@link HistorySink}，因此 {@link #close()} 只刷新缓冲，不会关闭共享的底层 sink。</p>
 */
public final class HistoryBatchBuffer implements HistorySink {

    private static final int INITIAL_CAPACITY =
            com.exchange.common.rpc.BatchLimits.BATCH_MAX_RECORDS;

    private final HistorySink delegate;
    private List<HistoryEvent> pending = new ArrayList<>(INITIAL_CAPACITY);

    public HistoryBatchBuffer(HistorySink delegate) {
        if (delegate == null) {
            throw new IllegalArgumentException("delegate must not be null");
        }
        this.delegate = delegate;
    }

    @Override
    public boolean enabled() {
        return delegate.enabled();
    }

    /** 历史总关闭时先刷新本批；底层 sink 由创建它的服务统一关闭，不在各 Slot 重复关闭。 */
    @Override
    public void close() {
        flushBatch();
    }

    /** 刷新本批并转发底层 sink 的 flush（服务关闭时由单一所有者调用）。 */
    @Override
    public void flush() {
        flushBatch();
        delegate.flush();
    }

    @Override
    public HistoryStats stats() {
        return delegate.stats();
    }

    /** 把当前消息集累计的事件作为一个批次交给 history 模块；返回本次提交的事件数。 */
    public int flushBatch() {
        if (pending.isEmpty()) {
            return 0;
        }
        List<HistoryEvent> batch = pending;
        pending = new ArrayList<>(Math.max(INITIAL_CAPACITY, batch.size()));
        delegate.onBatch(batch);
        return batch.size();
    }

    public boolean hasPending() {
        return !pending.isEmpty();
    }

    /**
     * 丢弃尚未刷出的历史事件并返回事件快照。
     *
     * <p>启动回放使用：这些事件仍需按批次是否超过 applied 水位决定是否产出，不能直接写
     * 历史库，也不能留到正常消费后的第一批再次刷出。</p>
     */
    public java.util.List<HistoryEvent> drainBatch() {
        if (pending.isEmpty()) {
            return java.util.List.of();
        }
        java.util.List<HistoryEvent> batch = pending;
        pending = new ArrayList<>(Math.max(INITIAL_CAPACITY, batch.size()));
        return batch;
    }

    @Override
    public void onTrade(
            long tradeId,
            int symbolId,
            long price,
            long quantity,
            long amount,
            long takerOrderId,
            long makerOrderId,
            byte takerSide,
            long executedAtMicros) {
        if (!delegate.enabled()) {
            return;
        }
        HistoryEvent event = new HistoryEvent();
        event.kind = HistoryEvent.TRADE;
        event.tsMicros = executedAtMicros;
        event.tradeId = tradeId;
        event.symbolId = symbolId;
        event.price = price;
        event.quantity = quantity;
        event.amount = amount;
        event.takerOrderId = takerOrderId;
        event.makerOrderId = makerOrderId;
        event.takerSide = takerSide;
        pending.add(event);
    }

    @Override
    public void onOrder(
            long orderId,
            long userId,
            int symbolId,
            byte side,
            byte status,
            long price,
            long quantity,
            long filledQuantity,
            long remainingQuantity,
            long createdAtMicros,
            long updatedAtMicros) {
        if (!delegate.enabled()) {
            return;
        }
        HistoryEvent event = new HistoryEvent();
        event.kind = HistoryEvent.ORDER;
        event.tsMicros = createdAtMicros;
        event.updatedAtMicros = updatedAtMicros;
        event.orderId = orderId;
        event.userId = userId;
        event.symbolId = symbolId;
        event.side = side;
        event.status = status;
        event.price = price;
        event.quantity = quantity;
        event.filledQuantity = filledQuantity;
        event.remainingQuantity = remainingQuantity;
        pending.add(event);
    }

    @Override
    public void onReject(
            long orderId,
            long userId,
            int symbolId,
            byte side,
            byte reason,
            long price,
            long quantity,
            long failedAtMicros) {
        if (!delegate.enabled()) {
            return;
        }
        HistoryEvent event = new HistoryEvent();
        event.kind = HistoryEvent.REJECT;
        event.tsMicros = failedAtMicros;
        event.orderId = orderId;
        event.userId = userId;
        event.symbolId = symbolId;
        event.side = side;
        event.reason = reason;
        event.price = price;
        event.quantity = quantity;
        pending.add(event);
    }

    @Override
    public void onFundsFlow(
            long userId,
            int accountId,
            byte op,
            long orderId,
            long tradeId,
            long amount,
            long availableAfter,
            long frozenAfter,
            long occurredAtMicros) {
        if (!delegate.enabled()) {
            return;
        }
        HistoryEvent event = new HistoryEvent();
        event.kind = HistoryEvent.FUNDS;
        event.tsMicros = occurredAtMicros;
        event.userId = userId;
        event.accountId = accountId;
        event.op = op;
        event.orderId = orderId;
        event.tradeId = tradeId;
        event.amount = amount;
        event.availableAfter = availableAfter;
        event.frozenAfter = frozenAfter;
        pending.add(event);
    }

    @Override
    public void onBatch(List<HistoryEvent> events) {
        if (events == null || events.isEmpty() || !delegate.enabled()) {
            return;
        }
        pending.addAll(events);
    }
}
