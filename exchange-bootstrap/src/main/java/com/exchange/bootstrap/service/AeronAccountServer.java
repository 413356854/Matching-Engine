package com.exchange.bootstrap.service;

import com.exchange.account.partition.AccountEngine;
import com.exchange.common.rpc.AccountRpcCodec;
import com.exchange.transport.aeron.AeronRpcServer;

/** Aeron request/response endpoint for the Account service (Order requests). */
public final class AeronAccountServer implements AutoCloseable {

    private final AeronRpcServer server;

    private AeronAccountServer(AeronRpcServer server) {
        this.server = server;
    }

    public static AeronAccountServer start(AeronSettings settings, AccountEngine accountEngine) {
        AeronRpcServer server = AeronRpcServer.start(
                settings.aeronDir(),
                settings.channel(),
                settings.accountRequestStream(),
                settings.accountReplyStream(),
                "account",
                payload -> {
                    AccountRpcCodec.Request request = AccountRpcCodec.decode(payload);
                    byte result = switch (request.type()) {
                        case AccountRpcCodec.TYPE_FREEZE -> accountEngine.freezeForOrder(
                                request.accountId(),
                                request.orderId(),
                                request.freezeId(),
                                request.symbolId(),
                                request.side(),
                                request.price(),
                                request.quantity());
                        case AccountRpcCodec.TYPE_RELEASE ->
                                accountEngine.releaseOrder(request.accountId(), request.orderId());
                        case AccountRpcCodec.TYPE_SETTLE -> accountEngine.settleTrade(
                                request.tradeId(),
                                request.symbolId(),
                                request.takerOrderId(),
                                request.makerOrderId(),
                                request.takerAccountId(),
                                request.makerAccountId(),
                                request.price(),
                                request.quantity(),
                                request.takerSide());
                        default -> throw new IllegalArgumentException(
                                "unknown account rpc type: " + request.type());
                    };
                    return AccountRpcCodec.encodeResult(result);
                });
        return new AeronAccountServer(server);
    }

    @Override
    public void close() {
        server.close();
    }
}