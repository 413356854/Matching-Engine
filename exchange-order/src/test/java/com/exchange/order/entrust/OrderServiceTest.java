package com.exchange.order.entrust;

import static org.assertj.core.api.Assertions.assertThat;

import com.exchange.common.api.OrderRequest;
import com.exchange.common.notify.OrderNotificationRecord;
import com.exchange.common.history.HistorySink;
import com.exchange.common.market.OrderStatus;
import com.exchange.common.market.RejectReason;
import com.exchange.common.market.Side;
import com.exchange.order.entrust.impl.OrderServiceImpl;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

class OrderServiceTest {

    private static final int SYMBOL = 1;

    private record FreezeCmd(long userId, long orderId, int accountId, long amount) {
    }

    private record ReleaseCmd(long userId, long orderId, int accountId, long amount) {
    }

    private record SettleCmd(
            long userId, long tradeId, long orderId,
            int debitAccountId, long debitAmount, int creditAccountId, long creditAmount) {
    }

    private static final class RecordingAccountPort implements AsyncAccountPort {
        final List<FreezeCmd> freezes = new ArrayList<>();
        final List<ReleaseCmd> releases = new ArrayList<>();
        final List<SettleCmd> settlements = new ArrayList<>();

        @Override
        public void freeze(
                long userId, long orderId, long freezeId, int symbolId, int accountId, long amount) {
            freezes.add(new FreezeCmd(userId, orderId, accountId, amount));
        }

        @Override
        public void release(long userId, long orderId, int accountId, long amount) {
            releases.add(new ReleaseCmd(userId, orderId, accountId, amount));
        }

        @Override
        public void settleFill(
                long userId, long tradeId, long orderId,
                int debitAccountId, long debitAmount, int creditAccountId, long creditAmount) {
            settlements.add(new SettleCmd(
                    userId, tradeId, orderId,
                    debitAccountId, debitAmount, creditAccountId, creditAmount));
        }
    }

    private final RecordingAccountPort account = new RecordingAccountPort();
    private final RecordingNotificationSink notifications = new RecordingNotificationSink();
    private final OrderService service = new OrderServiceImpl(
            account,
            Map.of(SYMBOL, new OrderService.EngineSpec(1024, 1024, 0, 1)),
            HistorySink.NOOP,
            OrderHistorySink.NOOP,
            TradeHistorySink.NOOP,
            notifications);
    private long nextCorrelation = 1_000L;

    private static OrderRequest request(
            long orderId, long userId, byte side, long price, long quantity) {
        return new OrderRequest(
                orderId, userId, SYMBOL, side, (byte) 0, price, quantity, "c-" + orderId, 1L);
    }

    /** 提交并立即回成功冻结回执，返回该委托的通知快照。 */
    private OrderNotificationRecord submit(OrderRequest request) {
        long correlationId = ++nextCorrelation;
        service.submitAsync(request, correlationId);
        service.onFreezeAck(
                request.orderId(), request.orderId(), request.userId(), SYMBOL,
                AsyncAccountPort.OK);
        return notifications.byOrder.get(request.orderId());
    }

    @Test
    void restingOrderThenCrossingTradeSettlesAndReportsFill() {
        OrderNotificationRecord sell = submit(request(1L, 10L, Side.SELL.code(), 100L, 10L));
        assertThat(sell.status()).isEqualTo(OrderStatus.NEW.code());
        assertThat(account.freezes).hasSize(1);
        assertThat(account.freezes.get(0)).isEqualTo(new FreezeCmd(10L, 1L, 0, 10L));

        OrderNotificationRecord buy = submit(request(2L, 20L, Side.BUY.code(), 100L, 4L));
        assertThat(buy.status()).isEqualTo(OrderStatus.FILLED.code());
        assertThat(buy.filledQuantity()).isEqualTo(4L);
        assertThat(account.settlements).hasSize(2);
        long tradeId = account.settlements.get(0).tradeId();
        assertThat(account.settlements.get(0))
                .isEqualTo(new SettleCmd(20L, tradeId, 2L, 1, 400L, 0, 4L));
        assertThat(account.settlements.get(1))
                .isEqualTo(new SettleCmd(10L, tradeId, 1L, 0, 4L, 1, 400L));
        assertThat(service.hasSettlementFailure()).isFalse();
    }

    @Test
    void submitDoesNotDeduplicateOrderIdInOrderModule() {
        submit(request(3L, 10L, Side.BUY.code(), 99L, 5L));
        // orderId 重复判断由外部接入模块负责；OrderService 每次都按新委托发起冻结。
        submit(request(3L, 10L, Side.BUY.code(), 99L, 5L));
        assertThat(account.freezes).hasSize(2);
    }

    @Test
    void insufficientFreezeRejectsOrder() {
        long correlationId = ++nextCorrelation;
        service.submitAsync(request(4L, 10L, Side.BUY.code(), 100L, 1L), correlationId);
        service.onFreezeAck(4L, 4L, 10L, SYMBOL, AsyncAccountPort.INSUFFICIENT_FUNDS);
        OrderNotificationRecord result = notifications.byOrder.get(4L);
        assertThat(result.status()).isEqualTo(OrderStatus.REJECTED.code());
        assertThat(result.rejectReason()).isEqualTo(RejectReason.INSUFFICIENT_FUNDS.code());
    }

    @Test
    void cancelReleasesFrozenFunds() {
        submit(request(5L, 10L, Side.SELL.code(), 101L, 5L));
        long correlationId = ++nextCorrelation;
        service.cancelAsync(5L, 10L, SYMBOL, correlationId);
        OrderNotificationRecord canceled = notifications.byOrder.get(5L);
        assertThat(canceled.status()).isEqualTo(OrderStatus.CANCELED.code());
        assertThat(account.releases).containsExactly(new ReleaseCmd(10L, 5L, 0, 5L));
    }

    @Test
    void unknownCancelIsIgnored() {
        long correlationId = ++nextCorrelation;
        service.cancelAsync(999L, 10L, SYMBOL, correlationId);
        assertThat(notifications.byOrder).isEmpty();
        assertThat(account.releases).isEmpty();
    }
}
