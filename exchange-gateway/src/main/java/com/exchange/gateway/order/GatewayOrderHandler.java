package com.exchange.gateway.order;

import com.exchange.common.api.OrderQueryRequest;
import com.exchange.common.api.OrderQueryResult;
import com.exchange.common.api.OrderRequest;
import com.exchange.common.api.OrderResult;

/** Gateway -> order service port. Implemented by bootstrap (Aeron order handler). */
public interface GatewayOrderHandler {

    /**
     * 提交新委托。{@code request.orderId()} 不生效（请求端不能指定），实现方必须由系统内部
     * 生成 orderId（当前为单调递增序列号），并在返回的 {@link OrderResult} 中带回归一化后的
     * orderId。返回结果只表示请求已入队受理，订单状态/成交由后续推送链路负责。
     */
    OrderResult submit(OrderRequest request);

    OrderResult cancel(long orderId, long userId, int symbolId);

    /** 前端用户查询本人当前（非终态）委托列表；userId 必须为已鉴权用户且大于 0。 */
    OrderQueryResult query(OrderQueryRequest request);
}
