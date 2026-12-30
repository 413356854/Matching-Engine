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
    /** 累计成交金额（计价币最小单位），用于计算委托通知的成交均价。 */
    public long filledAmount;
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
    /** 用户下单到达 Gateway 的高精度 epoch 微秒时间戳，用于委托通知端到端延迟统计。 */
    public long submittedAtMicros;
    /** 用户下单到达 Gateway 的高精度单调时间戳（System.nanoTime），同主机跨进程精确算延迟。 */
    public long submittedAtNanos;
    /** 用户下单时指定的 clientOrderId（未指定为空串）；委托通知原样带回用于下单对标。 */
    public String clientOrderId = "";
    /** 进入终态并写委托历史的时间。 */
    public long updatedAtMicros;
    /** 终态委托历史是否已经交给出口，保证每个委托只产生一条 history 记录。 */
    public boolean archived;
    /** 装箱后的 orderId 缓存：复用于 orders 与实时索引集合的键，避免热路径反复 Long 装箱。 */
    public Long orderIdKey;
    /** 装箱后的 userId 缓存：复用于实时索引 Map 的键，避免热路径反复 Long 装箱。 */
    public Long userIdKey;
}
