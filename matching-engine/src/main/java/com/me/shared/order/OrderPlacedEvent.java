package com.me.shared.order;

import java.time.Instant;

/**
 * 已支付委托事件：委托模块在冻结成功后，<b>进程内</b>交给 {@code MatchingEngine} 撮合，
 * 不再写入 Kafka {@code me.orders}。
 *
 * <p>数量按 {@code 10^-baseRawScale}（基础币账本原始精度）存储，价格按
 * {@code 10^-priceScale}（交易对价格 tick）存储；成交金额按计价币
 * {@code quoteRawScale}（账本原始精度）的最小单位计算（见
 * {@code com.me.shared.money.Amounts}）；{@code frozenAmount} 也是计价币原始最小单位。
 *
 * <p><b>只投递一次</b>：委托状态机只在 {@code ACCEPTED → PAID} 时生成该事件；重复的
 * 冻结成功回执按委托状态忽略，不会再次送入撮合。
 */
public record OrderPlacedEvent(
        long orderId,
        long userId,
        String symbol,
        OrderSide side,
        OrderType type,
        long price,
        long quantity,
        String frozenCurrency,
        long frozenAmount,
        Instant placedAt,
        int priceScale,
        int baseRawScale,
        int quoteRawScale) {

    /** 兼容旧事件 / 测试：没有精度信息时金额按 {@code price × quantity} 的原始乘积处理。 */
    public OrderPlacedEvent(long orderId, long userId, String symbol, OrderSide side,
                            OrderType type, long price, long quantity, String frozenCurrency,
                            long frozenAmount, Instant placedAt) {
        this(orderId, userId, symbol, side, type, price, quantity, frozenCurrency,
                frozenAmount, placedAt, 0, 0, 0);
    }
}
