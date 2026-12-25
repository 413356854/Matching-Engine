package com.exchange.order.entrust;

import com.exchange.common.history.OrderHistoryRecord;

/**
 * 委托终态历史出口。OrderService 在委托进入终态时调用一次。
 *
 * <p>实现方必须在当前 Order Slot 线程内完成缓冲/投递准备，不得阻塞，也不得抛异常。
 * Aeron 模式下由 {@code AeronOrderServer.SlotAgent} 按 lane 缓冲，并在当前入站批次结束时
 * 以批次信封发送到 {@code order-slot-N-history-aeron}。</p>
 */
@FunctionalInterface
public interface OrderHistorySink {

    OrderHistorySink NOOP = record -> {
    };

    void onOrderHistory(OrderHistoryRecord record);
}
