package com.exchange.common.api;

/**
 * Cross-module order request (gateway -> order service).
 *
 * <p>{@code amount} 是市价买入的计价币预算（最小单位）；限价单、卖单必须为 0。
 * 保留 9 参数构造器兼容旧调用方（amount=0）。</p>
 *
 * <p>{@code timestamp}：Gateway 入口用 {@code HighResClock.tagMonotonicNanos(System.nanoTime())}
 * 写入带标记的单调高精度时间戳（复用既有 8 字节字段，不改变 WAL 线格式），Order 侧据此
 * 还原 {@code submittedAtNanos} 并换算 epoch 微秒；无标记值按旧 epoch 毫秒/微秒兼容。</p>
 */
public record OrderRequest(
        long orderId,
        long userId,
        int symbolId,
        byte side,
        byte orderType,
        long price,
        long quantity,
        String clientOrderId,
        long timestamp,
        long amount) {

    /** 兼容旧调用方：无市价买入预算，amount = 0。 */
    public OrderRequest(
            long orderId,
            long userId,
            int symbolId,
            byte side,
            byte orderType,
            long price,
            long quantity,
            String clientOrderId,
            long timestamp) {
        this(orderId, userId, symbolId, side, orderType, price, quantity,
                clientOrderId, timestamp, 0L);
    }
}
