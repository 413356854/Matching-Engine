package com.exchange.common.history;

import java.util.Objects;

/**
 * 委托完结后写入委托历史表 {@code order_history} 的终态记录。
 *
 * <p>与逐事件委托快照不同，只在 FILLED / CANCELED / REJECTED 终态产生一条。记录由
 * Order Slot 通过 {@code order-slot-N-history-aeron} 批次发送，history 模块消费后写入
 * QuestDB。{@code createdAtMicros} 是定稿时间戳，重试或补发时必须保持不变。</p>
 *
 * <p><b>可变性约定：</b>为配合生产端（Order update lane 出口）与消费端（history
 * OrderHistoryConsumer / ArchiveReplayConsumer）的对象池复用，本类型为可变类，池化路径会通过
 * {@link #set} 原地覆盖字段（字段全部为原始类型，老年代池对象不产生跨代引用）。池化路径传给
 * {@code OrderHistoryWriter} 的记录仅在当次调用期间有效，如需在调用返回后继续持有（缓存、异步、
 * 测试断言等），请使用 {@link #copy()} 复制独立实例；非池化路径仍可通过 11 参构造创建独立实例。</p>
 */
public final class OrderHistoryRecord {

    private long orderId;
    private long userId;
    private int symbolId;
    private byte side;
    private byte status;
    private long price;
    private long quantity;
    private long filledQuantity;
    private long remainingQuantity;
    private long createdAtMicros;
    private long updatedAtMicros;

    /** 供对象池预分配的空实例；使用前必须调用 {@link #set} 或使用 11 参构造。 */
    public OrderHistoryRecord() {
    }

    public OrderHistoryRecord(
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
        set(orderId, userId, symbolId, side, status, price, quantity,
                filledQuantity, remainingQuantity, createdAtMicros, updatedAtMicros);
    }

    /** 原地覆盖全部字段（对象池复用）；返回 {@code this} 便于链式调用。 */
    public OrderHistoryRecord set(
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
        this.orderId = orderId;
        this.userId = userId;
        this.symbolId = symbolId;
        this.side = side;
        this.status = status;
        this.price = price;
        this.quantity = quantity;
        this.filledQuantity = filledQuantity;
        this.remainingQuantity = remainingQuantity;
        this.createdAtMicros = createdAtMicros;
        this.updatedAtMicros = updatedAtMicros;
        return this;
    }

    /** 复制当前字段为独立实例（需要长期持有记录引用时使用）。 */
    public OrderHistoryRecord copy() {
        return new OrderHistoryRecord(
                orderId, userId, symbolId, side, status, price, quantity,
                filledQuantity, remainingQuantity, createdAtMicros, updatedAtMicros);
    }

    public long orderId() {
        return orderId;
    }

    public long userId() {
        return userId;
    }

    public int symbolId() {
        return symbolId;
    }

    public byte side() {
        return side;
    }

    public byte status() {
        return status;
    }

    public long price() {
        return price;
    }

    public long quantity() {
        return quantity;
    }

    public long filledQuantity() {
        return filledQuantity;
    }

    public long remainingQuantity() {
        return remainingQuantity;
    }

    public long createdAtMicros() {
        return createdAtMicros;
    }

    public long updatedAtMicros() {
        return updatedAtMicros;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (!(o instanceof OrderHistoryRecord that)) {
            return false;
        }
        return orderId == that.orderId
                && userId == that.userId
                && symbolId == that.symbolId
                && side == that.side
                && status == that.status
                && price == that.price
                && quantity == that.quantity
                && filledQuantity == that.filledQuantity
                && remainingQuantity == that.remainingQuantity
                && createdAtMicros == that.createdAtMicros
                && updatedAtMicros == that.updatedAtMicros;
    }

    @Override
    public int hashCode() {
        return Objects.hash(orderId, userId, symbolId, side, status, price, quantity,
                filledQuantity, remainingQuantity, createdAtMicros, updatedAtMicros);
    }

    @Override
    public String toString() {
        return "OrderHistoryRecord[orderId=" + orderId
                + ", userId=" + userId
                + ", symbolId=" + symbolId
                + ", side=" + side
                + ", status=" + status
                + ", price=" + price
                + ", quantity=" + quantity
                + ", filledQuantity=" + filledQuantity
                + ", remainingQuantity=" + remainingQuantity
                + ", createdAtMicros=" + createdAtMicros
                + ", updatedAtMicros=" + updatedAtMicros + ']';
    }
}
