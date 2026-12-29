package com.exchange.order.entrust;

import com.exchange.common.context.OrderLaneContext;

/**
 * 委托终态历史出口。OrderService 在委托进入终态时调用一次。
 *
 * <p>实现方必须在当前 Order Slot 线程内完成缓冲/投递准备，不得阻塞、不得抛异常。
 * 记录实例由实现方自行获取（Aeron 模式下由 {@code AeronOrderServer.SlotAgent} 按 lane
 * 从对象池复用并原地写入，再在当前入站批次结束时以批次信封发送到
 * {@code order-slot-N-history-aeron}），调用方只传原始字段、不构造记录对象；
 * 无历史出口时 {@link #NOOP} 不产生任何分配。</p>
 */
@FunctionalInterface
public interface OrderHistorySink {

    OrderHistorySink NOOP = (context, orderId, userId, symbolId, side, status, price, quantity,
                             filledQuantity, remainingQuantity, createdAtMicros,
                             updatedAtMicros) -> {
    };

    void onOrderHistory(
            OrderLaneContext context,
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
            long updatedAtMicros);
}
