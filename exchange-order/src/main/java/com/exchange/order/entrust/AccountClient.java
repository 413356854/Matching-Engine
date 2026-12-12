package com.exchange.order.entrust;

/**
 * Account service port used by the order service (in-process adapter in phase 5; Aeron RPC later).
 * Result codes intentionally mirror the account module's AccountResult codes.
 */
public interface AccountClient {

    byte OK = 0;
    byte INSUFFICIENT_FUNDS = 1;
    byte UNKNOWN_ORDER = 2;
    byte DUPLICATE = 3;
    byte INVALID = 4;
    byte INSUFFICIENT_FROZEN = 5;
    byte CAPACITY = 6;

    byte freezeForOrder(
            long accountId, long orderId, long freezeId, int symbolId, byte side, long price, long quantity);

    byte releaseOrder(long accountId, long orderId);

    byte settleTrade(
            long tradeId,
            int symbolId,
            long takerOrderId,
            long makerOrderId,
            long takerAccountId,
            long makerAccountId,
            long price,
            long quantity,
            byte takerSide);
}