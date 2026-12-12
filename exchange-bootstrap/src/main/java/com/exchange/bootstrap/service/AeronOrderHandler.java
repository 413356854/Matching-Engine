package com.exchange.bootstrap.service;

import com.exchange.common.api.OrderRequest;
import com.exchange.common.api.OrderResult;
import com.exchange.common.market.RejectReason;
import com.exchange.common.rpc.OrderRpcCodec;
import com.exchange.gateway.order.GatewayOrderHandler;
import com.exchange.transport.aeron.AeronRpcClient;
import java.lang.System.Logger;
import java.lang.System.Logger.Level;
import java.util.List;

/** GatewayOrderHandler implementation over Aeron request/response (Gateway -> Order). */
public final class AeronOrderHandler implements GatewayOrderHandler, AutoCloseable {

    private static final Logger LOG = System.getLogger(AeronOrderHandler.class.getName());
    private final AeronRpcClient client;
    private final long timeoutMillis;

    public AeronOrderHandler(AeronRpcClient client, long timeoutMillis) {
        this.client = client;
        this.timeoutMillis = timeoutMillis;
    }

    @Override
    public OrderResult submit(OrderRequest request) {
        try {
            return OrderRpcCodec.decodeResult(
                    client.request(OrderRpcCodec.encodeSubmit(request), timeoutMillis));
        } catch (RuntimeException e) {
            LOG.log(Level.ERROR, "order rpc submit failed", e);
            return rejected(request.orderId(), request.accountId(), request.symbolId());
        }
    }

    @Override
    public OrderResult cancel(long orderId, long accountId, int symbolId) {
        try {
            return OrderRpcCodec.decodeResult(
                    client.request(OrderRpcCodec.encodeCancel(orderId, accountId, symbolId), timeoutMillis));
        } catch (RuntimeException e) {
            LOG.log(Level.ERROR, "order rpc cancel failed", e);
            return rejected(orderId, accountId, symbolId);
        }
    }

    private static OrderResult rejected(long orderId, long accountId, int symbolId) {
        return new OrderResult(
                false, RejectReason.QUEUE_FULL.code(), orderId, accountId, symbolId,
                (byte) 0, 0L, 0L, 0L, 0L, (byte) 4, List.of());
    }

    @Override
    public void close() {
        client.close();
    }
}