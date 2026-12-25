package com.exchange.order.entrust;

/**
 * Order Slot → Account Slot 的异步账户出口（并行下单链路）。
 *
 * <p>方法把命令交给实现后**立即返回**：异步 Aeron 实现先按当前入站消息集把命令编码收集到
 * 冻结/解冻或结算账单列表，待消息集执行完后再由 Order Slot Worker 分别批量投递到 Account
 * WAL。冻结结果通过 {@code FREEZE_ACK} 回到 Order Slot 入口队列，由
 * {@link OrderService#onFreezeAck} 处理；结算/解冻执行后不回执。</p>
 *
 * <p>线程约束：异步模式下每 Order Slot 的 insert/update 两条固定线程会并发调用；
 * 实现必须线程安全，或按调用线程分别收集（Order Slot Aeron 实现使用后者）。</p>
 */
public interface AsyncAccountPort {

    /** 冻结回执结果码：成功（与 Account 模块的 AccountResult.OK 一致）。 */
    byte OK = 0;
    /** 冻结回执结果码：余额不足（与 Account 模块的 AccountResult.INSUFFICIENT_FUNDS 一致）。 */
    byte INSUFFICIENT_FUNDS = 1;

    /** 投递冻结请求（币种账户与金额由 Order 计算）。 */
    void freeze(
            long userId,
            long orderId,
            long freezeId,
            int symbolId,
            int accountId,
            long amount);

    /** 投递解冻请求（撤单/成交剩余释放）；无回执。 */
    void release(long userId, long orderId, int accountId, long amount);

    /** 投递一个账户的成交结算（先扣冻结，再入账）；无回执。 */
    void settleFill(
            long userId,
            long tradeId,
            long orderId,
            int debitAccountId,
            long debitAmount,
            int creditAccountId,
            long creditAmount);
}
