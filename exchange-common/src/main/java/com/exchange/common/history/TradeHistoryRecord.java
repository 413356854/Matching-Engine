package com.exchange.common.history;

import java.util.Objects;

/**
 * 撮合成交记录：每次撮合产生一笔成交时由 Order Slot 生成，经成交专用流
 * {@code order-slot-N-trade-aeron} 发往 history 模块并写入 {@code mf_trade}。
 *
 * <p>一笔成交同时属于吃单方和挂单方，因此每笔 tradeId 只产生一条记录，包含双方
 * orderId；{@code amount = price × quantity}，{@code executedAtMicros} 为稳定成交时间。</p>
 *
 * <p><b>可变性约定：</b>为配合生产端（Order update lane 出口）与消费端（history
 * TradeHistoryConsumer / ArchiveReplayConsumer、marketdata TradeStreamConsumer）的对象池复用，
 * 本类型为可变类，池化路径会通过 {@link #set} 原地覆盖字段（字段全部为原始类型，老年代池对象
 * 不产生跨代引用）。池化路径传给 {@code TradeHistoryWriter}/{@code RecentTradeCache} 的记录
 * 仅在当次调用期间有效，如需在调用返回后继续持有（缓存、异步、测试断言等），请使用
 * {@link #copy()} 复制独立实例；非池化路径仍可通过 9 参构造创建独立实例。</p>
 */
public final class TradeHistoryRecord {

    private long tradeId;
    private int symbolId;
    private long price;
    private long quantity;
    private long amount;
    private long takerOrderId;
    private long makerOrderId;
    private byte takerSide;
    private long executedAtMicros;

    /** 供对象池预分配的空实例；使用前必须调用 {@link #set} 或使用 9 参构造。 */
    public TradeHistoryRecord() {
    }

    public TradeHistoryRecord(
            long tradeId,
            int symbolId,
            long price,
            long quantity,
            long amount,
            long takerOrderId,
            long makerOrderId,
            byte takerSide,
            long executedAtMicros) {
        set(tradeId, symbolId, price, quantity, amount,
                takerOrderId, makerOrderId, takerSide, executedAtMicros);
    }

    /** 原地覆盖全部字段（对象池复用）；返回 {@code this} 便于链式调用。 */
    public TradeHistoryRecord set(
            long tradeId,
            int symbolId,
            long price,
            long quantity,
            long amount,
            long takerOrderId,
            long makerOrderId,
            byte takerSide,
            long executedAtMicros) {
        this.tradeId = tradeId;
        this.symbolId = symbolId;
        this.price = price;
        this.quantity = quantity;
        this.amount = amount;
        this.takerOrderId = takerOrderId;
        this.makerOrderId = makerOrderId;
        this.takerSide = takerSide;
        this.executedAtMicros = executedAtMicros;
        return this;
    }

    /** 复制当前字段为独立实例（需要长期持有记录引用时使用）。 */
    public TradeHistoryRecord copy() {
        return new TradeHistoryRecord(
                tradeId, symbolId, price, quantity, amount,
                takerOrderId, makerOrderId, takerSide, executedAtMicros);
    }

    public long tradeId() {
        return tradeId;
    }

    public int symbolId() {
        return symbolId;
    }

    public long price() {
        return price;
    }

    public long quantity() {
        return quantity;
    }

    public long amount() {
        return amount;
    }

    public long takerOrderId() {
        return takerOrderId;
    }

    public long makerOrderId() {
        return makerOrderId;
    }

    public byte takerSide() {
        return takerSide;
    }

    public long executedAtMicros() {
        return executedAtMicros;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (!(o instanceof TradeHistoryRecord that)) {
            return false;
        }
        return tradeId == that.tradeId
                && symbolId == that.symbolId
                && price == that.price
                && quantity == that.quantity
                && amount == that.amount
                && takerOrderId == that.takerOrderId
                && makerOrderId == that.makerOrderId
                && takerSide == that.takerSide
                && executedAtMicros == that.executedAtMicros;
    }

    @Override
    public int hashCode() {
        return Objects.hash(tradeId, symbolId, price, quantity, amount,
                takerOrderId, makerOrderId, takerSide, executedAtMicros);
    }

    @Override
    public String toString() {
        return "TradeHistoryRecord[tradeId=" + tradeId
                + ", symbolId=" + symbolId
                + ", price=" + price
                + ", quantity=" + quantity
                + ", amount=" + amount
                + ", takerOrderId=" + takerOrderId
                + ", makerOrderId=" + makerOrderId
                + ", takerSide=" + takerSide
                + ", executedAtMicros=" + executedAtMicros + ']';
    }
}
