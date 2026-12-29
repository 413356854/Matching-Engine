package com.exchange.common.context;

/**
 * 不透明的 Order lane 执行上下文标记。
 *
 * <p>Order Slot 的 insert/update 两条 lane 在不同线程上并发执行，使用同一组业务对象；
 * 接入层（例如 Aeron Order Slot Worker）在进入一条 lane 批次时创建/持有自己的上下文对象，
 * 通过 {@code OrderService}、撮合回调以及各 Order 出口方法的首参显式透传，避免热路径重复
 * 查询 {@link ThreadLocal}。业务模块只透传、不解释该上下文；具体实现由装配层决定。</p>
 */
public interface OrderLaneContext {
}
