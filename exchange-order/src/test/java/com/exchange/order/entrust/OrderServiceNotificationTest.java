package com.exchange.order.entrust;

import static org.assertj.core.api.Assertions.assertThat;

import com.exchange.common.api.OrderRequest;
import com.exchange.common.context.OrderLaneContext;
import com.exchange.common.entity.OrderRecord;
import com.exchange.common.history.HistorySink;
import com.exchange.common.market.OrderStatus;
import com.exchange.common.market.RejectReason;
import com.exchange.common.market.Side;
import com.exchange.common.notify.OrderNotificationRecord;
import com.exchange.common.time.HighResClock;
import com.exchange.order.entrust.impl.OrderServiceImpl;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.Map;
import org.junit.jupiter.api.Test;

/**
 * 委托通知结果集：freezeAck 收集下单成功/失败通知，撮合后覆盖为最终成交状态，
 * 只携带基本参数（数量、成交量、成交金额、均价、失败原因、更新时间）。
 */
class OrderServiceNotificationTest {

    private static final int SYMBOL = 1;

    private static final class NoopAsyncAccount implements AsyncAccountPort {
        @Override
        public void freeze(
                long userId, long orderId, long freezeId, int symbolId, int accountId, long amount) {
        }

        @Override
        public void release(long userId, long orderId, int accountId, long amount) {
        }

        @Override
        public void settleFill(
                long userId, long tradeId, long orderId,
                int debitAccountId, long debitAmount, int creditAccountId, long creditAmount) {
        }
    }

    /** 模拟 SlotAgent 的通知结果集：按 orderId 覆盖，只保留最新状态。 */
    private final Map<Long, OrderNotificationRecord> notifications = new LinkedHashMap<>();
    private final OrderService service = new OrderServiceImpl(
            new NoopAsyncAccount(),
            Map.of(SYMBOL, new OrderService.EngineSpec(1_024, 1_024, 0, 1)),
            HistorySink.NOOP,
            OrderHistorySink.NOOP,
            TradeHistorySink.NOOP,
            new RecordingSink(notifications));
    private long nextCorrelation = 1_000L;

    private static OrderRequest limit(long orderId, long userId, Side side, long price, long qty) {
        return new OrderRequest(
                orderId, userId, SYMBOL, side.code(), (byte) 0,
                price, qty, "c-" + orderId, 1L);
    }

    private void submitAndAck(OrderRequest request, byte result) {
        long correlationId = ++nextCorrelation;
        service.submitAsync(request, correlationId);
        service.onFreezeAck(
                request.orderId(), request.orderId(), request.userId(),
                request.symbolId(), result);
    }

    @Test
    void freezeAckSuccessCollectsNewAndFreezeFailureCollectsRejectReason() {
        submitAndAck(limit(1L, 10L, Side.SELL, 100L, 5L), AsyncAccountPort.OK);

        OrderNotificationRecord accepted = notifications.get(1L);
        assertThat(accepted).isNotNull();
        assertThat(accepted.clientOrderId()).isEqualTo("c-1");
        assertThat(accepted.userId()).isEqualTo(10L);
        assertThat(accepted.symbolId()).isEqualTo(SYMBOL);
        assertThat(accepted.status()).isEqualTo(OrderStatus.NEW.code());
        assertThat(accepted.rejectReason()).isEqualTo(RejectReason.NONE.code());
        assertThat(accepted.quantity()).isEqualTo(5L);
        assertThat(accepted.filledQuantity()).isZero();
        assertThat(accepted.filledAmount()).isZero();
        assertThat(accepted.submittedAtMicros()).isPositive();
        assertThat(accepted.updatedAtMicros())
                .isGreaterThanOrEqualTo(accepted.submittedAtMicros());
        assertThat(accepted.updatedAtMicros())
                .isGreaterThan(HighResClock.epochMicros() - 5_000_000L);

        submitAndAck(
                limit(2L, 20L, Side.BUY, 100L, 7L), AsyncAccountPort.INSUFFICIENT_FUNDS);
        OrderNotificationRecord rejected = notifications.get(2L);
        assertThat(rejected).isNotNull();
        assertThat(rejected.status()).isEqualTo(OrderStatus.REJECTED.code());
        assertThat(rejected.rejectReason())
                .isEqualTo(RejectReason.INSUFFICIENT_FUNDS.code());
        assertThat(rejected.quantity()).isEqualTo(7L);
        assertThat(rejected.filledQuantity()).isZero();
        assertThat(rejected.filledAmount()).isZero();
    }

    @Test
    void validationRejectEmitsRejectedNotificationAndPreservesSubmittedTimestamp() {
        long submittedAt = HighResClock.epochMicros() - 2_000L;
        OrderRequest invalid = new OrderRequest(
                50L, 50L, SYMBOL, Side.BUY.code(), (byte) 0,
                100L, 0L, "bad-50", submittedAt);
        service.submitAsync(invalid, ++nextCorrelation);

        OrderNotificationRecord rejected = notifications.get(50L);
        assertThat(rejected).isNotNull();
        assertThat(rejected.clientOrderId()).isEqualTo("bad-50");
        assertThat(rejected.status()).isEqualTo(OrderStatus.REJECTED.code());
        assertThat(rejected.rejectReason()).isEqualTo(RejectReason.INVALID_ORDER.code());
        assertThat(rejected.quantity()).isZero();
        assertThat(rejected.submittedAtMicros()).isEqualTo(submittedAt);
        assertThat(rejected.updatedAtMicros())
                .isGreaterThanOrEqualTo(submittedAt)
                .isGreaterThanOrEqualTo(HighResClock.epochMicros() - 5_000_000L);

        // 正常委托：Gateway 入口打标高精度单调时间戳贯穿到 freezeAck 成功通知。
        long sellSubmittedNanos = HighResClock.monotonicNanos() - 3_000_000L;
        long sellSubmittedAt = HighResClock.epochMicrosOf(sellSubmittedNanos);
        OrderRequest sell = new OrderRequest(
                51L, 51L, SYMBOL, Side.SELL.code(), (byte) 0,
                100L, 2L, "sell-51", HighResClock.tagMonotonicNanos(sellSubmittedNanos));
        submitAndAck(sell, AsyncAccountPort.OK);
        OrderNotificationRecord accepted = notifications.get(51L);
        assertThat(accepted.status()).isEqualTo(OrderStatus.NEW.code());
        assertThat(accepted.submittedAtMicros()).isEqualTo(sellSubmittedAt);
        assertThat(accepted.submittedAtNanos()).isEqualTo(sellSubmittedNanos);
        assertThat(accepted.updatedAtMicros())
                .isGreaterThanOrEqualTo(sellSubmittedAt)
                .isGreaterThanOrEqualTo(HighResClock.epochMicros() - 5_000_000L);
    }

    @Test
    void matchingOverwritesFreezeAckNotificationWithFinalFillState() {
        submitAndAck(limit(10L, 10L, Side.SELL, 100L, 1L), AsyncAccountPort.OK);
        submitAndAck(limit(11L, 11L, Side.SELL, 200L, 1L), AsyncAccountPort.OK);
        notifications.clear();

        // 买 3 @ 200 吃掉 1@100 + 1@200：买方部分成交挂单，累计成交金额 300、均价 150。
        submitAndAck(limit(20L, 20L, Side.BUY, 200L, 3L), AsyncAccountPort.OK);

        assertThat(notifications).containsOnlyKeys(10L, 11L, 20L);
        OrderNotificationRecord taker = notifications.get(20L);
        assertThat(taker.status()).isEqualTo(OrderStatus.PARTIALLY_FILLED.code());
        assertThat(taker.quantity()).isEqualTo(3L);
        assertThat(taker.filledQuantity()).isEqualTo(2L);
        assertThat(taker.filledAmount()).isEqualTo(300L);
        assertThat(taker.rejectReason()).isEqualTo(RejectReason.NONE.code());
        // maker 11 在本次撮合中完全成交。
        OrderNotificationRecord maker200 = notifications.get(11L);
        assertThat(maker200.status()).isEqualTo(OrderStatus.FILLED.code());
        assertThat(maker200.userId()).isEqualTo(11L);
        assertThat(maker200.quantity()).isEqualTo(1L);
        assertThat(maker200.filledQuantity()).isEqualTo(1L);
        assertThat(maker200.filledAmount()).isEqualTo(200L);
        // maker 10 在本次撮合中完全成交。
        OrderNotificationRecord maker100 = notifications.get(10L);
        assertThat(maker100.status()).isEqualTo(OrderStatus.FILLED.code());
        assertThat(maker100.quantity()).isEqualTo(1L);
        assertThat(maker100.filledQuantity()).isEqualTo(1L);
        assertThat(maker100.filledAmount()).isEqualTo(100L);
    }

    @Test
    void cancelAndDustCloseCollectCanceledStatusWithFilledState() {
        submitAndAck(limit(30L, 30L, Side.SELL, 100L, 5L), AsyncAccountPort.OK);
        submitAndAck(limit(31L, 31L, Side.BUY, 100L, 2L), AsyncAccountPort.OK);
        notifications.clear();

        long correlationId = ++nextCorrelation;
        service.cancelAsync(30L, 30L, SYMBOL, correlationId);
        OrderNotificationRecord canceled = notifications.get(30L);
        assertThat(canceled).isNotNull();
        assertThat(canceled.status()).isEqualTo(OrderStatus.CANCELED.code());
        assertThat(canceled.quantity()).isEqualTo(5L);
        assertThat(canceled.filledQuantity()).isEqualTo(2L);
        assertThat(canceled.filledAmount()).isEqualTo(200L);
        assertThat(canceled.rejectReason()).isEqualTo(RejectReason.NONE.code());
    }

    @Test
    void rejectedCancelEmitsRejectedNotificationWithoutRemovingOrder() {
        submitAndAck(limit(60L, 60L, Side.SELL, 100L, 5L), AsyncAccountPort.OK);
        notifications.clear();

        // 非本人撤单：与成功撤单平级的拒绝分支同样推送委托通知（REJECTED/UNKNOWN_ORDER）。
        service.cancelAsync(60L, 99L, SYMBOL, ++nextCorrelation);

        OrderNotificationRecord rejected = notifications.get(60L);
        assertThat(rejected).isNotNull();
        assertThat(rejected.orderId()).isEqualTo(60L);
        assertThat(rejected.userId()).isEqualTo(99L);
        assertThat(rejected.symbolId()).isEqualTo(SYMBOL);
        assertThat(rejected.status()).isEqualTo(OrderStatus.REJECTED.code());
        assertThat(rejected.rejectReason()).isEqualTo(RejectReason.UNKNOWN_ORDER.code());
        assertThat(rejected.quantity()).isZero();
        assertThat(rejected.filledQuantity()).isZero();
        assertThat(rejected.filledAmount()).isZero();
        assertThat(rejected.updatedAtMicros()).isPositive();
        assertThat(rejected.updatedAtMicros()).isGreaterThanOrEqualTo(rejected.submittedAtMicros());
        // 原订单未被撤单，仍留在活动委托表。
        assertThat(service.queryUserOrders(60L, SYMBOL, 0, 0, 10).orders()).hasSize(1);

        // 真正不存在的委托仍按忽略处理，不产生通知。
        service.cancelAsync(999L, 60L, SYMBOL, ++nextCorrelation);
        assertThat(notifications).doesNotContainKey(999L);
    }

    @Test
    void scaledSymbolNotificationUsesQuoteAmountAndPriceScaleAverage() {
        int priceScale = 2;
        int baseScale = 8;
        int quoteScale = 6;
        Map<Long, OrderNotificationRecord> scaledNotifications = new LinkedHashMap<>();
        OrderService scaled = new OrderServiceImpl(
                new NoopAsyncAccount(),
                Map.of(SYMBOL, new OrderService.EngineSpec(
                        1_024, 1_024, 0, 1, priceScale, baseScale, quoteScale)),
                HistorySink.NOOP,
                OrderHistorySink.NOOP,
                TradeHistorySink.NOOP,
                new RecordingSink(scaledNotifications));
        long price = 1_000_000L;          // 10,000.00
        long quantity = 100_000_000L;     // 1 BTC
        OrderRequest sell = new OrderRequest(
                40L, 40L, SYMBOL, Side.SELL.code(), (byte) 0,
                price, quantity, "sell-40", 1L);
        scaled.submitAsync(sell, 1L);
        scaled.onFreezeAck(40L, 40L, 40L, SYMBOL, AsyncAccountPort.OK);
        // 挂单冻结成功时的下单成功通知：未成交均价 0。

        OrderRequest buy = new OrderRequest(
                41L, 41L, SYMBOL, Side.BUY.code(), (byte) 0,
                price, quantity, "buy-41", 2L);
        scaled.submitAsync(buy, 2L);
        scaled.onFreezeAck(41L, 41L, 41L, SYMBOL, AsyncAccountPort.OK);

        OrderNotificationRecord filled = scaledNotifications.get(41L);
        assertThat(filled.status()).isEqualTo(OrderStatus.FILLED.code());
        assertThat(filled.filledQuantity()).isEqualTo(quantity);
        assertThat(filled.filledAmount()).isEqualTo(10_000_000_000L);
    }

    /** 测试通知出口：把状态/成交原始值转成通知记录放入 map（模拟 SlotAgent 的写入）。 */
    private static final class RecordingSink implements OrderNotificationSink {
        private final Map<Long, OrderNotificationRecord> target;

        private RecordingSink(Map<Long, OrderNotificationRecord> target) {
            this.target = target;
        }

        private void putFromOrder(
                OrderRecord record, byte rejectReason, long updatedAtMicros) {
            target.put(record.orderId, new OrderNotificationRecord(
                    record.orderId,
                    record.userId,
                    record.symbolId,
                    record.status,
                    rejectReason,
                    record.quantity,
                    record.filledQuantity,
                    record.filledAmount,
                    record.submittedAtMicros > 0L
                            ? record.submittedAtMicros
                            : record.createdAtMicros,
                    record.submittedAtNanos,
                    updatedAtMicros,
                    record.clientOrderId));
        }

        @Override
        public void onOrderCreated(
                OrderLaneContext context,
                OrderRecord record, byte rejectReason, long updatedAtMicros) {
            putFromOrder(record, rejectReason, updatedAtMicros);
        }

        @Override
        public void onOrderStatus(
                OrderLaneContext context,
                OrderRecord record, byte rejectReason, long updatedAtMicros) {
            putFromOrder(record, rejectReason, updatedAtMicros);
        }

        @Override
        public void onOrderFill(
                OrderLaneContext context,
                OrderRecord record, long fillQuantity, long fillAmount,
                long updatedAtMicros) {
            putFromOrder(record, RejectReason.NONE.code(), updatedAtMicros);
        }

        @Override
        public void onRequestRejected(
                OrderLaneContext context,
                long orderId, long userId, int symbolId, byte rejectReason, long quantity,
                long submittedAtMicros, long submittedAtNanos, long updatedAtMicros,
                String clientOrderId) {
            target.put(orderId, new OrderNotificationRecord(
                    orderId,
                    userId,
                    symbolId,
                    OrderStatus.REJECTED.code(),
                    rejectReason,
                    quantity,
                    0L,
                    0L,
                    submittedAtMicros,
                    submittedAtNanos,
                    updatedAtMicros,
                    clientOrderId));
        }
    }
}
