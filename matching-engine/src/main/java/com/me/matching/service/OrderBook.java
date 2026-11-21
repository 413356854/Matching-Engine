package com.me.matching.service;

import com.me.matching.dto.MatchResult;
import com.me.matching.entity.BookOrder;
import com.me.matching.vo.DepthSnapshot;
import com.me.matching.vo.OrderBookSnapshot;
import com.me.shared.order.OrderPlacedEvent;
import com.me.shared.order.OrderSide;
import com.me.shared.order.OrderType;

/**
 * 单个交易对的订单簿。
 *
 * <p>撮合写入由 {@code MatchingEngine} 的引擎对象锁串行化：下单撮合与撤单不会同时进入
 * 同一订单簿；生产形态下 Kafka key=symbol 还保证同一交易对的命令落在同一分区、按序消费。
 * 实现需要额外保证 REST 深度查询和撮合写入不会同时修改 / 遍历内部结构，具体同步策略
 * 由实现决定。
 */
public interface OrderBook {

    String symbol();

    /**
     * 处理一笔新委托：先与对手方限价单撮合。限价单未成交部分挂入订单簿；市价单按
     * IOC 处理，未成交部分撤销（不挂单），由委托模块退回剩余冻结资金。
     *
     * <p>金额按数量基准 floor；金额为 0 的成交不产生。剩余数量在当前价格永远算不出
     * 非零金额的挂单会被移除（{@link MatchResult#closedOrderIds()}），taker 剩余是
     * 粉尘时不挂单（{@link MatchResult#remainingRested()} = false），两者都由委托模块
     * 按终态收尾并退回未使用冻结。
     *
     * <p>同一 {@code orderId} 只会由委托模块以 {@code ACCEPTED → PAID} 的状态推进投递一次。
     */
    MatchResult place(OrderPlacedEvent order);

    /**
     * 撤单：从订单簿移除指定 orderId 的挂单。
     *
     * <p>{@code side} / {@code type} / {@code price} 用于直接定位挂单所在的价格梯；
     * 委托的方向、类型、价格在生命周期内不变。返回被移除的挂单（携带撤消时的剩余数量）；
     * 委托不在簿中（已全部成交、尚未挂单或重复撤单）时返回 {@code null}。市价单按 IOC
     * 处理，从不挂单，因此对市价单撤单总是返回 {@code null}。
     */
    BookOrder cancel(long orderId, OrderSide side, OrderType type, long price);

    /**
     * 只读深度快照：按价格聚合前 {@code levels} 个价位。
     *
     * @param levels 请求的价位数量，1..100，超出范围由实现夹取
     */
    DepthSnapshot depth(int levels);

    /** 指定方向上仍在簿中的限价单数量。 */
    int limitOrderCount(OrderSide side);

    /** 按 orderId 查找挂单，找不到返回 {@code null}（测试 / 运维查看用）。 */
    BookOrder find(long orderId);

    /**
     * 备份快照用的完整只读副本。
     *
     * <p>必须与撮合 / 撤单写入互斥；实现应持有与 {@link #place} / {@link #cancel}
     * 相同的同步设施，保证复制期间订单簿不会变化。
     */
    OrderBookSnapshot snapshot();
}
