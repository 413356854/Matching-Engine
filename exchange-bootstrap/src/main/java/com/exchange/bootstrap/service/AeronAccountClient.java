package com.exchange.bootstrap.service;

import com.exchange.common.rpc.AccountRpcCodec;
import com.exchange.order.entrust.AccountClient;
import com.exchange.transport.aeron.AeronRpcClient;
import java.lang.System.Logger;
import java.lang.System.Logger.Level;

/** AccountClient implementation over Aeron request/response (Order -> Account). */
public final class AeronAccountClient implements AccountClient, AutoCloseable {

    private static final Logger LOG = System.getLogger(AeronAccountClient.class.getName());
    private final AeronRpcClient client;
    private final long timeoutMillis;

    public AeronAccountClient(AeronRpcClient client, long timeoutMillis) {
        this.client = client;
        this.timeoutMillis = timeoutMillis;
    }

    @Override
    public byte freezeForOrder(
            long accountId, long orderId, long freezeId, int symbolId, byte side, long price, long quantity) {
        return call(AccountRpcCodec.encodeFreeze(
                accountId, orderId, freezeId, symbolId, side, price, quantity));
    }

    @Override
    public byte releaseOrder(long accountId, long orderId) {
        return call(AccountRpcCodec.encodeRelease(accountId, orderId));
    }

    @Override
    public byte settleTrade(
            long tradeId,
            int symbolId,
            long takerOrderId,
            long makerOrderId,
            long takerAccountId,
            long makerAccountId,
            long price,
            long quantity,
            byte takerSide) {
        return call(AccountRpcCodec.encodeSettle(
                tradeId, symbolId, takerOrderId, makerOrderId, takerAccountId, makerAccountId,
                price, quantity, takerSide));
    }

    private byte call(byte[] request) {
        try {
            return AccountRpcCodec.decodeResult(client.request(request, timeoutMillis));
        } catch (RuntimeException e) {
            LOG.log(Level.ERROR, "account rpc failed", e);
            return AccountClient.CAPACITY;
        }
    }

    @Override
    public void close() {
        client.close();
    }
}