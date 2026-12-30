package com.exchange.gateway.order;

import com.exchange.common.api.OrderQueryRequest;
import com.exchange.common.api.OrderQueryResult;
import com.exchange.common.api.OrderRequest;
import com.exchange.common.api.OrderResult;

/** Gateway -> order service port. Implemented by bootstrap (Aeron order handler). */
public interface GatewayOrderHandler {

    /**
     * 提交新委托。{@code request.orderId()} 不生效（请求端不能指定，Gateway 清零占位）：
     * 系统 orderId 统一由 WAL 在写盘/分发前随 WAL 序列自增分配并随 WAL 持久化，
     * 实现方返回的 {@link OrderResult} 中 {@code orderId} 固定为 0（占位，不再由 Gateway 生成）。
     * 同步响应通过 {@code OrderAccepted} 帧原样返回用户 {@code clientOrderId}；真实 orderId
     * 与 clientOrderId 由后续委托通知（WebSocket orderNotification）一并推送。
     * 返回结果只表示请求已入队受理，订单状态/成交由后续推送链路负责。
     *
     * <p><b>对象生命周期：</b>实现方可在编码 + offer 完成后回收 {@code request}（例如
     * {@code AeronOrderHandler} 会在返回/异常时归还 {@link OrderRequestPool}）；
     * 调用方必须在调用 {@code submit} 前完成所需字段读取（含 clientOrderId），
     * 并且在 {@code submit} 返回后不得再读取、持有或复用同一 {@code OrderRequest} 实例。</p>
     */
    OrderResult submit(OrderRequest request);

    OrderResult cancel(long orderId, long userId, int symbolId);

    /** 前端用户查询本人当前（非终态）委托列表；userId 必须为已鉴权用户且大于 0。 */
    OrderQueryResult query(OrderQueryRequest request);
}
