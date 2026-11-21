package com.me.shared.order;

import java.util.Locale;

/**
 * 委托命令，来自 Kafka topic {@code me.order.commands-batch} 的跨模块契约。
 *
 * <p>由币币模块的下单接口或外部生产者写入；委托模块只通过
 * {@code com.me.order.mq.OrderCommandListener} 消费，Kafka 是唯一的下单入口。
 *
 * <p>{@code requestId} 是请求 / 查询标识，不参与防重；{@code orderId} 是委托的唯一标识，
 * 由下单入口统一生成。数量按 {@code 10^-baseRawScale}（基础币账本原始精度）存储，
 * 价格按 {@code 10^-priceScale}（交易对价格 tick）存储；金额按
 * {@code 10^-quoteRawScale}（计价币账本原始精度）存储。{@code priceScale} 只是价格 tick，
 * 不参与账本 long 换算；{@code baseRawScale} / {@code quoteRawScale} 与账户余额单位一致。
 *
 * <p>{@code amount} 只用于市价买入：它是前端按「参考价 × 1.05 × 数量」算出的计价币预算
 * （按 {@code 10^-quoteRawScale} 的最小单位），委托模块据此冻结计价币，撮合时按实际卖价
 * 把预算换成可买数量，未用完的部分退回。限价单、市价卖单固定为 0。
 */
public record OrderCommand(
        String requestId,
        long orderId,
        long userId,
        String symbol,
        OrderSide side,
        OrderType type,
        long price,
        long quantity,
        int priceScale,
        int baseRawScale,
        int quoteRawScale,
        long amount) {

    public OrderCommand {
        if (symbol != null) {
            symbol = symbol.strip().toUpperCase(Locale.ROOT);
        }
    }

    /**
     * 兼容旧命令 / 测试：没有精度信息时金额按 {@code price × quantity} 的原始乘积处理，
     * 且不携带市价买入预算。
     * 币币下单接口 / Kafka 入口会从交易对和币种配置补齐精度。
     */
    public OrderCommand(String requestId, long orderId, long userId, String symbol,
                        OrderSide side, OrderType type, long price, long quantity) {
        this(requestId, orderId, userId, symbol, side, type, price, quantity, 0, 0, 0, 0L);
    }

    /** 兼容不携带市价买入预算的调用方。 */
    public OrderCommand(String requestId, long orderId, long userId, String symbol,
                        OrderSide side, OrderType type, long price, long quantity,
                        int priceScale, int baseRawScale, int quoteRawScale) {
        this(requestId, orderId, userId, symbol, side, type, price, quantity,
                priceScale, baseRawScale, quoteRawScale, 0L);
    }

    public OrderCommand withScales(int priceScale, int baseRawScale, int quoteRawScale) {
        return new OrderCommand(requestId, orderId, userId, symbol, side, type, price, quantity,
                priceScale, baseRawScale, quoteRawScale, amount);
    }
}
