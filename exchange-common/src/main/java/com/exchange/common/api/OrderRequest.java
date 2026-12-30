package com.exchange.common.api;

import java.util.Objects;

/**
 * Cross-module order request (gateway -> order service).
 *
 * <p>{@code amount} 是市价买入的计价币预算（最小单位）；限价单、卖单必须为 0。
 * 保留 9 参数构造器兼容旧调用方（amount=0）。</p>
 *
 * <p>{@code timestamp}：Gateway 入口用 {@code HighResClock.tagMonotonicNanos(System.nanoTime())}
 * 写入带标记的单调高精度时间戳（复用既有 8 字节字段，不改变 WAL 线格式），Order 侧据此
 * 还原 {@code submittedAtNanos} 并换算 epoch 微秒；无标记值按旧 epoch 毫秒/微秒兼容。</p>
 *
 * <p><b>可变性约定：</b>为配合 Gateway 侧对象池（10,000 个实例预分配）避免每单分配，
 * 本类型为可变类（与 {@code SettleFill}/{@code Freeze} 一致）：调用方可通过
 * {@link #set}（全字段）或 {@link #setOrderId}（Gateway 清零 orderId 占位）原地更新字段。
 * 常规路径仍可直接使用 9/10 参构造创建独立实例；{@code equals/hashCode/toString}
 * 保持与原 record 语义一致。进入 Gateway 的 {@code submit} 后，实现在编码 + offer 完成
 * （含失败/异常路径）后可能把实例归还池中复用，调用方不得在 {@code submit} 返回后继续
 * 读取/持有该实例。</p>
 */
public final class OrderRequest {
    private long orderId;
    private long userId;
    private int symbolId;
    private byte side;
    private byte orderType;
    private long price;
    private long quantity;
    private String clientOrderId;
    private long timestamp;
    private long amount;

    /** 供对象池/复用路径预分配的空实例；使用前必须调用 {@link #set} 或 {@link #setOrderId}。 */
    public OrderRequest() {
    }

    public OrderRequest(
            long orderId,
            long userId,
            int symbolId,
            byte side,
            byte orderType,
            long price,
            long quantity,
            String clientOrderId,
            long timestamp,
            long amount) {
        set(orderId, userId, symbolId, side, orderType, price, quantity,
                clientOrderId, timestamp, amount);
    }

    /** 兼容旧调用方：无市价买入预算，amount = 0。 */
    public OrderRequest(
            long orderId,
            long userId,
            int symbolId,
            byte side,
            byte orderType,
            long price,
            long quantity,
            String clientOrderId,
            long timestamp) {
        set(orderId, userId, symbolId, side, orderType, price, quantity,
                clientOrderId, timestamp, 0L);
    }

    /** 原地覆盖全部字段（对象池复用）；返回 {@code this} 便于链式调用。 */
    public OrderRequest set(
            long orderId,
            long userId,
            int symbolId,
            byte side,
            byte orderType,
            long price,
            long quantity,
            String clientOrderId,
            long timestamp,
            long amount) {
        this.orderId = orderId;
        this.userId = userId;
        this.symbolId = symbolId;
        this.side = side;
        this.orderType = orderType;
        this.price = price;
        this.quantity = quantity;
        this.clientOrderId = clientOrderId;
        this.timestamp = timestamp;
        this.amount = amount;
        return this;
    }

    /** 兼容旧调用方：无市价买入预算，amount = 0。 */
    public OrderRequest set(
            long orderId,
            long userId,
            int symbolId,
            byte side,
            byte orderType,
            long price,
            long quantity,
            String clientOrderId,
            long timestamp) {
        return set(orderId, userId, symbolId, side, orderType, price, quantity,
                clientOrderId, timestamp, 0L);
    }

    /** 原地更新 orderId（Gateway 在编码前清零占位；系统订单号由 WAL 写盘/分发前原地赋号）。 */
    public void setOrderId(long orderId) {
        this.orderId = orderId;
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

    public byte orderType() {
        return orderType;
    }

    public long price() {
        return price;
    }

    public long quantity() {
        return quantity;
    }

    public String clientOrderId() {
        return clientOrderId;
    }

    public long timestamp() {
        return timestamp;
    }

    public long amount() {
        return amount;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (!(o instanceof OrderRequest that)) {
            return false;
        }
        return orderId == that.orderId
                && userId == that.userId
                && symbolId == that.symbolId
                && side == that.side
                && orderType == that.orderType
                && price == that.price
                && quantity == that.quantity
                && timestamp == that.timestamp
                && amount == that.amount
                && Objects.equals(clientOrderId, that.clientOrderId);
    }

    @Override
    public int hashCode() {
        int result = Long.hashCode(orderId);
        result = 31 * result + Long.hashCode(userId);
        result = 31 * result + symbolId;
        result = 31 * result + side;
        result = 31 * result + orderType;
        result = 31 * result + Long.hashCode(price);
        result = 31 * result + Long.hashCode(quantity);
        result = 31 * result + (clientOrderId == null ? 0 : clientOrderId.hashCode());
        result = 31 * result + Long.hashCode(timestamp);
        result = 31 * result + Long.hashCode(amount);
        return result;
    }

    @Override
    public String toString() {
        return "OrderRequest[orderId=" + orderId
                + ", userId=" + userId
                + ", symbolId=" + symbolId
                + ", side=" + side
                + ", orderType=" + orderType
                + ", price=" + price
                + ", quantity=" + quantity
                + ", clientOrderId=" + clientOrderId
                + ", timestamp=" + timestamp
                + ", amount=" + amount + ']';
    }
}
