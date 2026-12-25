package com.exchange.order.entrust;

import static org.assertj.core.api.Assertions.assertThat;

import com.exchange.common.api.OrderRequest;
import com.exchange.common.api.OrderResult;
import com.exchange.common.history.HistorySink;
import com.exchange.common.market.OrderStatus;
import com.exchange.common.market.RejectReason;
import com.exchange.common.market.Side;
import com.exchange.order.entrust.impl.OrderServiceImpl;
import java.lang.reflect.Field;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

/**
 * 异步下单状态机（设计文档 §4）：支付中 → 冻结回执 → 回下单成功 → 撮合 → 结算腿。
 * Gateway 结果不携带成交明细。
 */
class AsyncOrderServiceTest {

    private static final int SYMBOL = 1;

    private record FreezeCmd(
            long userId, long orderId, long freezeId, int symbolId, int accountId, long amount) {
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
            freezes.add(new FreezeCmd(userId, orderId, freezeId, symbolId, accountId, amount));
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

    private static final class RecordingResultSink implements OrderResultSink {
        final Map<Long, OrderResult> byCorrelation = new HashMap<>();

        @Override
        public void onOrderResult(long correlationId, OrderResult result) {
            byCorrelation.put(correlationId, result);
        }
    }

    private final RecordingAccountPort account = new RecordingAccountPort();
    private final RecordingResultSink sink = new RecordingResultSink();
    private final OrderService service = new OrderServiceImpl(
            account, sink,
            Map.of(SYMBOL, new OrderService.EngineSpec(1_024, 1_024, 0, 1)),
            HistorySink.NOOP);

    private static OrderRequest request(long orderId, long userId, Side side, long price, long qty) {
        return new OrderRequest(orderId, userId, SYMBOL, side.code(), (byte) 0, price, qty,
                "c-" + orderId, 1L);
    }

    @Test
    void orderRestsInFreezePendingUntilAckThenMatches() {
        service.submitAsync(request(1L, 10L, Side.SELL, 100L, 10L), 101L);
        assertThat(account.freezes).hasSize(1);
        assertThat(account.freezes.get(0).accountId()).isZero();
        assertThat(account.freezes.get(0).amount()).isEqualTo(10L);
        assertThat(service.pendingFreezeCount()).isEqualTo(1);
        assertThat(sink.byCorrelation).isEmpty();

        service.onFreezeAck(1L, 1L, 10L, SYMBOL, AsyncAccountPort.OK);
        assertThat(service.pendingFreezeCount()).isZero();
        OrderResult accepted = sink.byCorrelation.get(101L);
        assertThat(accepted).isNotNull();
        assertThat(accepted.accepted()).isTrue();
        assertThat(accepted.status()).isEqualTo(OrderStatus.NEW.code());

        // 买方吃单：撮合后异步投递买卖两条结算腿
        service.submitAsync(request(2L, 20L, Side.BUY, 100L, 4L), 102L);
        assertThat(account.freezes.get(1).accountId()).isEqualTo(1);
        assertThat(account.freezes.get(1).amount()).isEqualTo(400L);
        service.onFreezeAck(2L, 2L, 20L, SYMBOL, AsyncAccountPort.OK);
        OrderResult buy = sink.byCorrelation.get(102L);
        // Gateway 只收到冻结回执后的下单成功结果，不携带撮合后的成交明细
        assertThat(buy.accepted()).isTrue();
        assertThat(buy.status()).isEqualTo(OrderStatus.NEW.code());
        assertThat(buy.filledQuantity()).isZero();
        assertThat(buy.remainingQuantity()).isEqualTo(4L);
        assertThat(buy.trades()).isEmpty();
        // 撮合仍正常执行，并向 Account 投递买卖两条结算腿
        assertThat(account.settlements).hasSize(2);
        long tradeId = account.settlements.get(0).tradeId();
        assertThat(account.settlements.get(0))
                .isEqualTo(new SettleCmd(20L, tradeId, 2L, 1, 400L, 0, 4L));
        assertThat(account.settlements.get(1))
                .isEqualTo(new SettleCmd(10L, tradeId, 1L, 0, 4L, 1, 400L));
    }

    @Test
    void freezeRejectionRejectsOrderWithoutMatching() {
        service.submitAsync(request(3L, 30L, Side.BUY, 100L, 1L), 103L);
        assertThat(service.pendingFreezeCount()).isEqualTo(1);
        service.onFreezeAck(3L, 3L, 30L, SYMBOL, AsyncAccountPort.INSUFFICIENT_FUNDS);
        OrderResult result = sink.byCorrelation.get(103L);
        assertThat(result.accepted()).isFalse();
        assertThat(result.reason()).isEqualTo(RejectReason.INSUFFICIENT_FUNDS.code());
        assertThat(service.pendingFreezeCount()).isZero();
        assertThat(account.settlements).isEmpty();

        // 迟到/重复的成功回执不能把已拒绝的订单重新带入撮合。
        service.onFreezeAck(3L, 3L, 30L, SYMBOL, AsyncAccountPort.OK);
        assertThat(service.pendingFreezeCount()).isZero();
        assertThat(account.settlements).isEmpty();
        assertThat(sink.byCorrelation.get(103L)).isSameAs(result);

        // Order 不做重复检查：同 orderId 再次提交一律按新订单处理，重新发起冻结。
        service.submitAsync(request(3L, 30L, Side.BUY, 100L, 1L), 203L);
        assertThat(account.freezes).hasSize(2);
        assertThat(service.pendingFreezeCount()).isEqualTo(1);
        assertThat(sink.byCorrelation.get(203L)).isNull();
    }

    @Test
    void orderIsStoredInOrdersWithStatusUntilFreezeResult() throws Exception {
        OrderRequest pendingOrder = request(30L, 300L, Side.BUY, 100L, 1L);
        service.submitAsync(pendingOrder, 130L);

        assertThat(orderStatus(30L)).isEqualTo(OrderStatus.FREEZE_PENDING.code());
        assertThat(service.pendingFreezeCount()).isEqualTo(1);

        service.onFreezeAck(30L, 30L, 300L, SYMBOL, AsyncAccountPort.OK);
        assertThat(orderStatus(30L)).isEqualTo(OrderStatus.NEW.code());
        assertThat(service.pendingFreezeCount()).isZero();

        service.submitAsync(request(31L, 310L, Side.BUY, 100L, 1L), 131L);
        service.onFreezeAck(31L, 31L, 310L, SYMBOL, AsyncAccountPort.INSUFFICIENT_FUNDS);
        assertThat(activeOrders()).doesNotContainKey(31L);
        assertThat(service.pendingFreezeCount()).isZero();
    }

    @Test
    void mismatchedFreezeIdIsIgnoredWhileOrderStaysFreezePending() {
        OrderRequest pendingOrder = request(40L, 400L, Side.SELL, 100L, 2L);
        service.submitAsync(pendingOrder, 140L);
        service.onFreezeAck(40L, 999L, 400L, SYMBOL, AsyncAccountPort.OK);

        assertThat(service.pendingFreezeCount()).isEqualTo(1);
        assertThat(sink.byCorrelation).isEmpty();

        service.onFreezeAck(40L, 40L, 400L, SYMBOL, AsyncAccountPort.OK);

        assertThat(service.pendingFreezeCount()).isZero();
        OrderResult accepted = sink.byCorrelation.get(140L);
        assertThat(accepted.accepted()).isTrue();
        assertThat(accepted.status()).isEqualTo(OrderStatus.NEW.code());
    }

    @Test
    void orderServiceHasNoSeparatePendingStoreOrBusinessWal() {
        assertThat(OrderServiceImpl.class.getDeclaredFields())
                .extracting(Field::getName)
                .doesNotContain(
                        "results", "pendingOrders", "walDir", "walConfig",
                        "walWriters", "walSequences");
        assertThat(OrderServiceImpl.class.getDeclaredMethods())
                .extracting(java.lang.reflect.Method::getName)
                .doesNotContain("walEnabled", "walDir", "walAppendNewOrder", "walAppendCancelOrder");
    }

    @SuppressWarnings("unchecked")
    private Map<Long, Object> activeOrders() throws Exception {
        Field orders = OrderServiceImpl.class.getDeclaredField("orders");
        orders.setAccessible(true);
        return (Map<Long, Object>) orders.get(service);
    }

    private byte orderStatus(long orderId) throws Exception {
        Object record = activeOrders().get(orderId);
        assertThat(record).isNotNull();
        Field status = record.getClass().getDeclaredField("status");
        status.setAccessible(true);
        return status.getByte(record);
    }

    @Test
    void cancelBeforeFreezeAckIsIgnoredAndDoesNotChangeLaterAck() {
        service.submitAsync(request(4L, 40L, Side.BUY, 100L, 1L), 104L);
        service.cancelAsync(4L, 40L, SYMBOL, 105L);
        assertThat(sink.byCorrelation).isEmpty();
        assertThat(service.pendingFreezeCount()).isEqualTo(1);

        service.onFreezeAck(4L, 4L, 40L, SYMBOL, AsyncAccountPort.OK);
        OrderResult accepted = sink.byCorrelation.get(104L);
        assertThat(accepted.accepted()).isTrue();
        assertThat(accepted.status()).isEqualTo(OrderStatus.NEW.code());
        assertThat(sink.byCorrelation).doesNotContainKey(105L);
        assertThat(account.releases).isEmpty();
        assertThat(service.pendingFreezeCount()).isZero();

        // 已经处理完 FREEZE_ACK 的委托才可以撤销。
        service.cancelAsync(4L, 40L, SYMBOL, 106L);
        OrderResult canceled = sink.byCorrelation.get(106L);
        assertThat(canceled.status()).isEqualTo(OrderStatus.CANCELED.code());
        assertThat(account.releases).containsExactly(new ReleaseCmd(40L, 4L, 1, 100L));
    }

    @Test
    void cancelUnknownOrFreezeRejectedOrderIsIgnored() {
        service.cancelAsync(999L, 999L, SYMBOL, 199L);
        assertThat(sink.byCorrelation).isEmpty();

        service.submitAsync(request(31L, 310L, Side.BUY, 100L, 1L), 131L);
        service.onFreezeAck(31L, 31L, 310L, SYMBOL, AsyncAccountPort.INSUFFICIENT_FUNDS);
        assertThat(sink.byCorrelation).containsOnlyKeys(131L);

        service.cancelAsync(31L, 310L, SYMBOL, 132L);
        assertThat(sink.byCorrelation).containsOnlyKeys(131L);
        assertThat(account.releases).isEmpty();
        assertThat(account.settlements).isEmpty();
    }

    @Test
    void everyNewOrderIsSubmittedAsNewOrderWithoutDuplicateCheck() {
        service.submitAsync(request(5L, 50L, Side.BUY, 99L, 5L), 106L);
        service.submitAsync(request(5L, 50L, Side.BUY, 99L, 5L), 107L);
        // insert 线程不做重复判断：每次 newOrder 都按新委托发起冻结。
        assertThat(account.freezes).hasSize(2);
        assertThat(service.pendingFreezeCount()).isEqualTo(2);
        assertThat(sink.byCorrelation).isEmpty();
    }

    @Test
    void cancelRestingOrderReleasesAndReturnsTerminalResult() {
        service.submitAsync(request(7L, 70L, Side.SELL, 101L, 5L), 109L);
        service.onFreezeAck(7L, 7L, 70L, SYMBOL, AsyncAccountPort.OK);
        service.cancelAsync(7L, 70L, SYMBOL, 110L);
        OrderResult canceled = sink.byCorrelation.get(110L);
        assertThat(canceled.status()).isEqualTo(OrderStatus.CANCELED.code());
        assertThat(account.releases).containsExactly(new ReleaseCmd(70L, 7L, 0, 5L));
    }

    @Test
    void duplicateFreezeAckIsIgnored() {
        service.submitAsync(request(10L, 100L, Side.SELL, 100L, 1L), 113L);
        service.onFreezeAck(10L, 10L, 100L, SYMBOL, AsyncAccountPort.OK);
        OrderResult first = sink.byCorrelation.get(113L);
        service.onFreezeAck(10L, 10L, 100L, SYMBOL, AsyncAccountPort.OK);
        assertThat(sink.byCorrelation.get(113L)).isSameAs(first);
        assertThat(account.freezes).hasSize(1);
    }

    @Test
    void fullFillAtBetterPriceReleasesThePriceImprovementRemainder() {
        service.submitAsync(request(20L, 200L, Side.SELL, 90L, 10L), 120L);
        service.onFreezeAck(20L, 20L, 200L, SYMBOL, AsyncAccountPort.OK);
        service.submitAsync(request(21L, 210L, Side.BUY, 100L, 10L), 121L);
        assertThat(account.freezes.get(1).accountId()).isEqualTo(1);
        assertThat(account.freezes.get(1).amount()).isEqualTo(1_000L);

        service.onFreezeAck(21L, 21L, 210L, SYMBOL, AsyncAccountPort.OK);

        // 买单按限价冻结 1000，实际成交只扣 900，剩余 100 必须在完全成交时释放。
        assertThat(account.releases).containsExactly(new ReleaseCmd(210L, 21L, 1, 100L));
    }
}
