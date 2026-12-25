package com.exchange.common.entity;

/**
 * Order Slot 内存中的委托记录：保存撮合状态与本委托在 Account 中仍冻结的币种账户/金额。
 *
 * <p>仅由所属 Order Slot 的 insert/update 线程访问。</p>
 */
public final class OrderRecord {

    public long orderId;
    public long userId;
    public int symbolId;
    public byte side;
    /** {@code OrderType#code()}：0=限价，1=市价。 */
    public byte orderType;
    public long price;
    public long quantity;
    /** 原始请求携带的计价币预算（仅市价买入使用），用于冻结与撮合预算约束。 */
    public long requestedAmount;
    public long filledQuantity;
    public byte status;
    /** 本委托当前仍冻结在 Account 的币种账户与金额（Account 不保存该信息）。 */
    public int frozenAccountId;
    public long frozenRemaining;
    /** 本次冻结请求的标识（与 orderId 相同）。 */
    public long freezeId;
    /** 首次提交该委托的 correlationId；在写入 orders 前设置，仅 update 线程读取。 */
    public long correlationId;
    /** 进入 Order 时的服务器时间，委托历史表以它作为稳定主键时间戳。 */
    public long createdAtMicros;
    /** 进入终态并写委托历史的时间。 */
    public long updatedAtMicros;
    /** 终态委托历史是否已经交给出口，保证每个委托只产生一条 history 记录。 */
    public boolean archived;
}
