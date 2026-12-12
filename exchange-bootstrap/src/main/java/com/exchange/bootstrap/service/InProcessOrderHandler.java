package com.exchange.bootstrap.service;

import com.exchange.common.api.OrderRequest;
import com.exchange.common.api.OrderResult;
import com.exchange.gateway.order.GatewayOrderHandler;
import com.exchange.order.entrust.OrderService;

/** Gateway -> in-process Order service adapter (phase 5 dev wiring). */
public final class InProcessOrderHandler implements GatewayOrderHandler {

    private final OrderService orderService;

    public InProcessOrderHandler(OrderService orderService) {
        this.orderService = orderService;
    }

    @Override
    public OrderResult submit(OrderRequest request) {
        return orderService.submit(request);
    }

    @Override
    public OrderResult cancel(long orderId, long accountId, int symbolId) {
        return orderService.cancel(orderId, accountId, symbolId);
    }
}