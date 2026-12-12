package com.exchange.gateway.order;

import com.exchange.common.api.OrderRequest;
import com.exchange.common.api.OrderResult;

/** Gateway -> order service port. Implemented by bootstrap (in-process adapter in phase 5). */
public interface GatewayOrderHandler {

    OrderResult submit(OrderRequest request);

    OrderResult cancel(long orderId, long accountId, int symbolId);
}