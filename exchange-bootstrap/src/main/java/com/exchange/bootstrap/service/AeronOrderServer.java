package com.exchange.bootstrap.service;

import com.exchange.common.rpc.OrderRpcCodec;
import com.exchange.order.entrust.OrderService;
import com.exchange.transport.aeron.AeronRpcServer;

/** Aeron request/response endpoint for the Order service (Gateway requests). */
public final class AeronOrderServer implements AutoCloseable {

    private final AeronRpcServer server;

    private AeronOrderServer(AeronRpcServer server) {
        this.server = server;
    }

    public static AeronOrderServer start(AeronSettings settings, OrderService orderService) {
        AeronRpcServer server = AeronRpcServer.start(
                settings.aeronDir(),
                settings.channel(),
                settings.orderRequestStream(),
                settings.orderReplyStream(),
                "order",
                payload -> {
                    if (payload.length == 0) {
                        return new byte[0];
                    }
                    byte type = payload[0];
                    if (type == OrderRpcCodec.TYPE_SUBMIT) {
                        return OrderRpcCodec.encodeResult(
                                orderService.submit(OrderRpcCodec.decodeSubmit(payload)));
                    }
                    if (type == OrderRpcCodec.TYPE_CANCEL) {
                        OrderRpcCodec.CancelRequest request = OrderRpcCodec.decodeCancel(payload);
                        return OrderRpcCodec.encodeResult(orderService.cancel(
                                request.orderId(), request.accountId(), request.symbolId()));
                    }
                    throw new IllegalArgumentException("unknown order rpc type: " + type);
                });
        return new AeronOrderServer(server);
    }

    @Override
    public void close() {
        server.close();
    }
}