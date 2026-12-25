package com.exchange.gateway.batch;

import com.exchange.common.market.Side;

/**
 * Gateway 批量下单测试参数。
 *
 * <p>该接口只用于本地/压测环境模拟多个 Gateway 同时向 Order 下单；
 * {@code userId} 是下单用户 ID（与 admin 的 sys_user.id 一致），
 * {@code symbolId} 与 {@code config/market.properties} 的列表下标 + 1 对齐
 * （BTC-USDT=1、ETH-USDT=2）。</p>
 */
public record BatchTestRequest(
        int orders,
        long userId,
        int symbolId,
        byte side,
        long price,
        long quantity,
        String clientOrderIdPrefix) {

    public BatchTestRequest {
        if (orders <= 0) {
            throw new IllegalArgumentException("orders must be > 0");
        }
        if (userId <= 0L) {
            throw new IllegalArgumentException("userId must be > 0");
        }
        if (symbolId <= 0) {
            throw new IllegalArgumentException("symbolId must be > 0");
        }
        if (side != Side.BUY.code() && side != Side.SELL.code()) {
            throw new IllegalArgumentException("side must be BUY(0) or SELL(1)");
        }
        if (price <= 0L || quantity <= 0L) {
            throw new IllegalArgumentException("price and quantity must be > 0");
        }
        clientOrderIdPrefix = clientOrderIdPrefix == null || clientOrderIdPrefix.isBlank()
                ? "batch-"
                : clientOrderIdPrefix;
    }
}
