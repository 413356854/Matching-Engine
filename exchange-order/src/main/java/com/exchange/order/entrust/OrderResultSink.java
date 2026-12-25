package com.exchange.order.entrust;

import com.exchange.common.api.OrderResult;

/**
 * Order Slot 的结果出口：按 Gateway 请求的 correlationId 把委托受理结果发回该 Slot
 * 的结果流（{@code 1100 + slot}）。
 *
 * <p>新单在冻结回执成功后立即发布“下单成功”结果（只含 orderId 等委托标识/数量信息），
 * 不等待也不回传撮合产生的成交明细；成交事实由 {@link TradeHistorySink} 专用队列交给 history 落库。</p>
 *
 * <p>线程约束：异步模式下每 Order Slot 的 insert/update 两条固定线程会并发调用；
 * 实现必须线程安全，或按调用线程分别收集（Order Slot Aeron 实现使用后者）。</p>
 */
public interface OrderResultSink {

    void onOrderResult(long correlationId, OrderResult result);
}
