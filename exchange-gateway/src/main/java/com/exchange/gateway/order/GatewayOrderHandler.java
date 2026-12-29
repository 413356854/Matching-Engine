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
     *
     * <p><b>对象生命周期：</b>实现方可在编码 + offer 完成后回收 {@code request}（例如
     * {@code AeronOrderHandler} 会原地 {@code setOrderId} 并在返回/异常时归还
     * {@link OrderRequestPool}）；调用方必须在调用 {@code submit} 前完成所需字段读取，
     * 并且在 {@code submit} 返回后不得再读取、持有或复用同一 {@code OrderRequest} 实例。</p>
     */
    OrderResult submit(OrderRequest request);

    OrderResult cancel(long orderId, long userId, int symbolId);

    /** 前端用户查询本人当前（非终态）委托列表；userId 必须为已鉴权用户且大于 0。 */
    OrderQueryResult query(OrderQueryRequest request);
}
