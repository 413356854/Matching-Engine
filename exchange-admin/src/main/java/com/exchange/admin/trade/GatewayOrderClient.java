package com.exchange.admin.trade;

/**
 * Admin 下单桥接到 Gateway TCP 的端口（测试可替换实现）。
 *
 * <p>{@link Ack#accepted()} 只表示 Gateway 已把请求写入 Order Submit WAL 队列；
 * 资金冻结与撮合结果异步体现在当前委托 / 历史委托中。</p>
 */
public interface GatewayOrderClient {

    Ack submitOrder(
            long userId,
            int symbolId,
            byte side,
            byte orderType,
            long price,
            long quantity,
            long amount,
            String clientOrderId);

    Ack cancelOrder(long orderId, long userId, int symbolId, String clientOrderId);

    record Ack(boolean accepted, String reason, long orderId, String clientOrderId) {

        public static Ack accepted(long orderId) {
            return new Ack(true, null, orderId, "");
        }

        public static Ack accepted(long orderId, String clientOrderId) {
            return new Ack(true, null, orderId, clientOrderId == null ? "" : clientOrderId);
        }

        public static Ack rejected(String reason, long orderId) {
            return new Ack(false, reason, orderId, "");
        }

        public static Ack rejected(String reason, long orderId, String clientOrderId) {
            return new Ack(false, reason, orderId, clientOrderId == null ? "" : clientOrderId);
        }
    }
}
