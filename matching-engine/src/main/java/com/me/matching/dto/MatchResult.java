package com.me.matching.dto;

import com.me.matching.entity.Trade;
import java.util.List;

/**
 * 一笔新委托的撮合结果。
 *
 * <p>限价单未成交的剩余量挂入订单簿；市价单按 IOC（Immediate-Or-Cancel）处理：
 * 剩余量不挂单，由委托模块在撮合结束后撤销，并退回剩余冻结资金（市价买入退回未用完的
 * 计价币预算，市价卖出退回未成交的基础币）。
 *
 * <p><b>粉尘关闭</b>：金额按 {@code floor(price × quantity / 10^baseRawScale)} 计算；
 * 金额为 0 的成交不会生成。剩余数量在当前价位永远算不出非零金额的挂单会被引擎从簿中
 * 移除并放入 {@link #closedOrderIds}，由委托模块按终态收尾并退回未使用冻结；
 * taker 的剩余若是粉尘则不挂单（{@link #remainingRested} = false），同样由委托模块收尾。
 *
 * @param orderId            新委托 id
 * @param requestedQuantity  委托数量
 * @param filledQuantity     已成交量
 * @param remainingQuantity  未成交量
 * @param trades             本次撮合产生的成交，按撮合顺序排列（金额均 > 0）
 * @param duplicate          本次未撮合（例如委托正在撤单）
 * @param closedOrderIds     本次因剩余金额恒为 0 被引擎关闭的挂单
 * @param remainingRested    taker 剩余量是否已挂入订单簿
 */
public record MatchResult(
        long orderId,
        long requestedQuantity,
        long filledQuantity,
        long remainingQuantity,
        List<Trade> trades,
        boolean duplicate,
        List<Long> closedOrderIds,
        boolean remainingRested) {

    public MatchResult {
        trades = List.copyOf(trades);
        closedOrderIds = List.copyOf(closedOrderIds);
    }

    public boolean fullyFilled() {
        return !duplicate && remainingQuantity == 0;
    }

    public static MatchResult matched(long orderId, long requestedQuantity, long remainingQuantity,
                                      List<Trade> trades, List<Long> closedOrderIds,
                                      boolean remainingRested) {
        return new MatchResult(orderId, requestedQuantity, requestedQuantity - remainingQuantity,
                remainingQuantity, trades, false, closedOrderIds, remainingRested);
    }

    /** 兼容旧调用：没有粉尘关闭订单，剩余为 0 视为已结束。 */
    public static MatchResult matched(long orderId, long requestedQuantity, long remainingQuantity,
                                      List<Trade> trades) {
        return matched(orderId, requestedQuantity, remainingQuantity, trades,
                List.of(), remainingQuantity == 0);
    }

    /** 本次跳过撮合（委托正在撤单），不产生成交。 */
    public static MatchResult duplicate(long orderId, long requestedQuantity) {
        return new MatchResult(orderId, requestedQuantity, 0, requestedQuantity,
                List.of(), true, List.of(), true);
    }
}
