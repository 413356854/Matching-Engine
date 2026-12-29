package com.exchange.order.entrust;

import com.exchange.common.api.OrderQueryResult;
import com.exchange.common.api.OrderRequest;
import com.exchange.common.api.OrderResult;
import com.exchange.common.context.OrderLaneContext;
import com.exchange.common.market.OrderBookSnapshot;
import java.util.List;

/**
 * Order Slot 的委托核心：校验、撮合、结算编排。
 *
 * <p>Order 模块不保存结果表，也不做 orderId 重复判断：重复请求由外部接入模块（如接口请求模块）
 * 拦截，进入 Order 的一定是新委托。</p>
 *
 * <p>下单链路完全异步：收到委托先以 {@code FREEZE_PENDING} 状态登记，把冻结请求投递到账户所属
 * Account Slot 队列后立即返回；Account 的 {@code FREEZE_ACK} 回到本 Order Slot 队列后
 * （{@link #onFreezeAck}）才进入撮合、生成结算账单并回结果。</p>
 *
 * <p>线程约束：每条 Order Slot 使用固定的 insert/update 两条执行线程。
 * {@link #submitAsync} 只由 insert 线程调用；{@link #onFreezeAck} 与 {@link #cancelAsync}
 * 只由 update 线程调用。冻结/解冻、结算和历史回调可能从 insert/update 两条线程并发进入，
 * 调用方的出口实现必须线程安全或按调用线程隔离。</p>
 *
 * <p>默认实现见 {@code com.exchange.order.entrust.impl.OrderServiceImpl}。</p>
 */
public interface OrderService extends AutoCloseable {

    /**
     * @param baseAccountId  交易对基础币种账户的 accountId（卖单冻结该币种账户）
     * @param quoteAccountId 交易对计价币种账户的 accountId（买单冻结该币种账户）
     * @param priceScale     价格精度 10^-priceScale
     * @param baseRawScale   基础币账本原始精度 10^-baseRawScale
     * @param quoteRawScale  计价币账本原始精度 10^-quoteRawScale
     */
    record EngineSpec(
            int orderCapacity,
            int levelCapacity,
            int baseAccountId,
            int quoteAccountId,
            int priceScale,
            int baseRawScale,
            int quoteRawScale) {

        public EngineSpec {
            if (baseAccountId < 0 || quoteAccountId < 0) {
                throw new IllegalArgumentException(
                        "baseAccountId/quoteAccountId must be >= 0");
            }
            if (priceScale < 0 || priceScale > 18
                    || baseRawScale < 0 || baseRawScale > 18
                    || quoteRawScale < 0 || quoteRawScale > 18) {
                throw new IllegalArgumentException("scale out of range");
            }
        }

        /** 兼容旧配置：全部精度为 0（Matching Flash 账本口径 amount = price × quantity）。 */
        public EngineSpec(
                int orderCapacity, int levelCapacity, int baseAccountId, int quoteAccountId) {
            this(orderCapacity, levelCapacity, baseAccountId, quoteAccountId, 0, 0, 0);
        }
    }

    /**
     * 接收新委托：校验后以 {@code FREEZE_PENDING} 状态登记，把冻结请求投递到该账户所属
     * Account Slot 队列并立即返回。结果稍后通过 {@code FREEZE_ACK} 回到
     * {@link #onFreezeAck}，再按 correlationId 回给 Gateway。
     *
     * @param context 当前 lane 执行上下文（首参显式透传给各出口；非 lane 调用可为 null）
     */
    void submitAsync(OrderLaneContext context, OrderRequest request, long correlationId);

    /** 兼容旧调用方：无 lane 上下文（出口需自行忽略上下文或为测试/回放实现）。 */
    default void submitAsync(OrderRequest request, long correlationId) {
        submitAsync(null, request, correlationId);
    }

    /**
     * 冻结回执：成功后先向 Gateway 返回“下单成功”结果，再进入撮合；失败直接拒绝。
     */
    void onFreezeAck(
            OrderLaneContext context,
            long orderId,
            long freezeId,
            long userId,
            int symbolId,
            byte result);

    /** 兼容旧调用方：无 lane 上下文。 */
    default void onFreezeAck(
            long orderId, long freezeId, long userId, int symbolId, byte result) {
        onFreezeAck(null, orderId, freezeId, userId, symbolId, result);
    }

    /**
     * 撤单（异步）：只有已登记且状态已不是 {@code FREEZE_PENDING} 的委托才可以撤销。
     */
    void cancelAsync(
            OrderLaneContext context,
            long orderId,
            long userId,
            int symbolId,
            long correlationId);

    /** 兼容旧调用方：无 lane 上下文。 */
    default void cancelAsync(
            long orderId, long userId, int symbolId, long correlationId) {
        cancelAsync(null, orderId, userId, symbolId, correlationId);
    }

    /**
     * 前端用户查询本人当前（非终态）委托：只从 {@code ordersByUser} 索引取候选集合，
     * 再按 symbolId/status 过滤，按 orderId 倒序分页。
     *
     * @param userId     必填（必须大于 0），用户只能查询自己的委托
     * @param symbolId   0 表示不过滤交易对
     * @param statusMask {@code 1 << status} 位掩码，0 表示不过滤
     * @param offset     跳过条数
     * @param limit      最多返回条数
     */
    OrderQueryResult queryUserOrders(
            long userId, int symbolId, int statusMask, int offset, int limit);

    /**
     * 后台查询当前（非终态）委托：默认从 {@code ordersBySymbol} 索引取候选集合；
     * 若同时带 userId，则在 userId / symbolId 两个索引集合中取较小者遍历，
     * 再按全部条件过滤，按 orderId 倒序分页。
     *
     * @param symbolId   0 表示不过滤交易对（后台全量查询或仅按用户查询）
     * @param userId     0 表示不过滤用户
     * @param statusMask {@code 1 << status} 位掩码，0 表示不过滤
     * @param offset     跳过条数
     * @param limit      最多返回条数
     */
    OrderQueryResult queryAdminOrders(
            int symbolId, long userId, int statusMask, int offset, int limit);

    boolean hasSettlementFailure();

    /** 冻结中的委托数（{@code FREEZE_PENDING}）。 */
    int pendingFreezeCount();

    long settlementFailureCount();

    /** Modify is not part of the phase-5 MVP and is rejected explicitly. */
    OrderResult modify(long orderId, long userId, int symbolId);

    /** 本 Slot 负责的交易对 symbolId（升序）。 */
    List<Integer> symbolIds();

    /**
     * 交易对盘口变更版本号：OrderBook 每次入档 / 出档 / 撮合减量递增；
     * 未知交易对返回 0。
     */
    long bookVersion(int symbolId);

    /**
     * 读取交易对前 {@code depth} 档盘口快照（买盘降序、卖盘升序，档位带聚合数量与订单数）。
     *
     * <p><b>线程约束</b>：OrderBook 由 update 线程独占写，本方法只允许 update 线程在批次
     * 撮合结束后调用；其他线程并发读取会与撮合写竞争，导致档位数据不一致。未知交易对返回
     * {@code null}。</p>
     *
     * @param timestampMicros 快照时间（UTC 微秒）
     */
    OrderBookSnapshot depthSnapshot(int symbolId, int depth, long timestampMicros);

    /** 无本地持久化资源；保留生命周期入口以兼容调用方，队列消息的持久化由 WAL 模块负责。 */
    @Override
    void close();
}
