package com.exchange.bootstrap.service;

import com.exchange.account.AccountResult;
import com.exchange.account.partition.AccountEngine;
import com.exchange.order.entrust.AccountClient;

/** In-process Account service adapter used by dev launchers and end-to-end tests. */
public final class InProcessAccountClient implements AccountClient {

    private final AccountEngine accountEngine;

    public InProcessAccountClient(AccountEngine accountEngine) {
        this.accountEngine = accountEngine;
    }

    @Override
    public byte freezeForOrder(
            long accountId, long orderId, long freezeId, int symbolId, byte side, long price, long quantity) {
        return accountEngine.freezeForOrder(accountId, orderId, freezeId, symbolId, side, price, quantity);
    }

    @Override
    public byte releaseOrder(long accountId, long orderId) {
        return accountEngine.releaseOrder(accountId, orderId);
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
        return accountEngine.settleTrade(
                tradeId, symbolId, takerOrderId, makerOrderId, takerAccountId, makerAccountId,
                price, quantity, takerSide);
    }
}