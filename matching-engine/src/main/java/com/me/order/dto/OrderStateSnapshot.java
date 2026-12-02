package com.me.order.dto;

import java.util.List;

/**
 * 委托模块的内存状态快照：内存中仍保留的未完成委托（终态委托在发布历史事件后已移除，
 * 冻结失败的委托不保留）+ 成交结算 requestId 生成器当前值。
 *
 * <p>{@code tradeSettlementIdGenerator} 必须随快照保存；恢复后从该值继续生成，
 * 才能保证资金流水的 requestId 不与快照之前的数据重复（eventId 由账户模块的全局
 * 流水号分配，与结算 requestId 无关）。
 */
public record OrderStateSnapshot(
        List<OrderSnapshot> orders,
        long tradeSettlementIdGenerator) {
}
