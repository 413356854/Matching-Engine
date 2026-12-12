package com.exchange.order.entrust;

import static org.assertj.core.api.Assertions.assertThat;

import com.exchange.common.api.OrderRequest;
import com.exchange.common.api.OrderResult;
import com.exchange.common.market.OrderStatus;
import com.exchange.common.market.RejectReason;
import com.exchange.common.market.Side;
import java.util.Map;
import org.junit.jupiter.api.Test;

class OrderServiceTest {

    private static final int SYMBOL = 1;

    private static final class MockAccountClient implements AccountClient {
        byte freezeResult = OK;
        byte releaseResult = OK;
        byte settleResult = OK;
        int freezeCalls;
        int releaseCalls;
        int settleCalls;

        @Override
        public byte freezeForOrder(
                long accountId, long orderId, long freezeId, int symbolId, byte side, long price, long quantity) {
            freezeCalls++;
            return freezeResult;
        }

        @Override
        public byte releaseOrder(long accountId, long orderId) {
            releaseCalls++;
            return releaseResult;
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
            settleCalls++;
            return settleResult;
        }
    }

    private final MockAccountClient account = new MockAccountClient();
    private final OrderService service =
            new OrderService(account, Map.of(SYMBOL, new OrderService.EngineSpec(1024, 1024)));

    private static OrderRequest request(long orderId, long accountId, byte side, long price, long quantity) {
        return new OrderRequest(orderId, accountId, SYMBOL, side, (byte) 0, price, quantity, "c-" + orderId, 1L);
    }

    @Test
    void restingOrderThenCrossingTradeSettlesAndReportsFill() {
        OrderResult sell = service.submit(request(1L, 10L, Side.SELL.code(), 100L, 10L));
        assertThat(sell.accepted()).isTrue();
        assertThat(sell.status()).isEqualTo(OrderStatus.NEW.code());
        assertThat(account.freezeCalls).isEqualTo(1);

        OrderResult buy = service.submit(request(2L, 20L, Side.BUY.code(), 100L, 4L));
        assertThat(buy.accepted()).isTrue();
        assertThat(buy.filledQuantity()).isEqualTo(4L);
        assertThat(buy.status()).isEqualTo(OrderStatus.FILLED.code());
        assertThat(buy.trades()).hasSize(1);
        assertThat(buy.trades().get(0).price()).isEqualTo(100L);
        assertThat(buy.trades().get(0).quantity()).isEqualTo(4L);
        assertThat(account.settleCalls).isEqualTo(1);
        assertThat(service.hasSettlementFailure()).isFalse();
    }

    @Test
    void duplicateSubmitIsIdempotent() {
        OrderResult first = service.submit(request(3L, 10L, Side.BUY.code(), 99L, 5L));
        int freezes = account.freezeCalls;
        OrderResult duplicate = service.submit(request(3L, 10L, Side.BUY.code(), 99L, 5L));
        assertThat(duplicate).isSameAs(first);
        assertThat(account.freezeCalls).isEqualTo(freezes);
    }

    @Test
    void insufficientFreezeRejectsOrder() {
        account.freezeResult = AccountClient.INSUFFICIENT_FUNDS;
        OrderResult result = service.submit(request(4L, 10L, Side.BUY.code(), 100L, 1L));
        assertThat(result.accepted()).isFalse();
        assertThat(result.reason()).isEqualTo(RejectReason.INSUFFICIENT_FUNDS.code());
    }

    @Test
    void cancelAndExpireReleaseFrozenFunds() {
        service.submit(request(5L, 10L, Side.SELL.code(), 101L, 5L));
        OrderResult canceled = service.cancel(5L, 10L, SYMBOL);
        assertThat(canceled.accepted()).isTrue();
        assertThat(canceled.status()).isEqualTo(OrderStatus.CANCELED.code());
        assertThat(account.releaseCalls).isEqualTo(1);

        service.submit(request(6L, 10L, Side.SELL.code(), 102L, 5L));
        OrderResult expired = service.expire(6L, 10L, SYMBOL);
        assertThat(expired.accepted()).isTrue();
        assertThat(expired.status()).isEqualTo(OrderStatus.CANCELED.code());
        assertThat(account.releaseCalls).isEqualTo(2);
    }

    @Test
    void unknownCancelIsRejected() {
        OrderResult result = service.cancel(999L, 10L, SYMBOL);
        assertThat(result.accepted()).isFalse();
        assertThat(result.reason()).isEqualTo(RejectReason.UNKNOWN_ORDER.code());
    }

    @Test
    void settlementFailureIsExposed() {
        account.settleResult = AccountClient.INSUFFICIENT_FROZEN;
        service.submit(request(7L, 10L, Side.SELL.code(), 100L, 5L));
        service.submit(request(8L, 20L, Side.BUY.code(), 100L, 5L));
        assertThat(service.hasSettlementFailure()).isTrue();
    }
}