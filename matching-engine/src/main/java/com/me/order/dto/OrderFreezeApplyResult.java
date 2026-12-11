package com.me.order.dto;

import com.me.shared.order.OrderPlacedEvent;

/**
 * 冻结回执处理结论。
 *
 * <p>{@code handled=false} 表示回执没有对应的委托、与委托不匹配或委托已不处于
 * {@code ACCEPTED}；冻结回执代表账户侧已经动了账，这种落空是账实不一致，
 * 批次层按 fatal 处理（抛异常中止），不能静默忽略。{@code handled=true} 且
 * {@code placedEvent != null} 表示委托本次由 {@code ACCEPTED} 推进为 {@code PAID}，
 * 需要交给进程内撮合；{@code handled=true} 且 {@code placedEvent == null} 表示冻结
 * 失败，委托已从内存移除。
 */
public record OrderFreezeApplyResult(
        boolean handled,
        String reason,
        OrderPlacedEvent placedEvent) {

    /** 冻结成功，委托已支付，交给进程内撮合。 */
    public static OrderFreezeApplyResult placed(OrderPlacedEvent event) {
        return new OrderFreezeApplyResult(true, null, event);
    }

    /** 冻结失败，委托已拒绝。 */
    public static OrderFreezeApplyResult rejected(String reason) {
        return new OrderFreezeApplyResult(true, reason, null);
    }

    /** 回执与委托无关（委托不存在、requestId 不匹配或状态已终结），忽略。 */
    public static OrderFreezeApplyResult ignored(String reason) {
        return new OrderFreezeApplyResult(false, reason, null);
    }
}
