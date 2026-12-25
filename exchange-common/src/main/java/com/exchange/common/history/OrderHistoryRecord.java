package com.exchange.common.history;

/**
 * 委托完结后写入委托历史表 {@code order_history} 的终态记录。
 *
 * <p>与逐事件委托快照不同，只在 FILLED / CANCELED / REJECTED 终态产生一条。记录由
 * Order Slot 通过 {@code order-slot-N-history-aeron} 批次发送，history 模块消费后写入
 * QuestDB。{@code createdAtMicros} 是定稿时间戳，重试或补发时必须保持不变。</p>
 */
public record OrderHistoryRecord(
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
}
