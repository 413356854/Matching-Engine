package com.exchange.order.entrust;

import com.exchange.common.context.OrderLaneContext;
import com.exchange.common.entity.OrderRecord;
import com.exchange.common.market.OrderStatus;
import com.exchange.common.market.RejectReason;
import com.exchange.common.notify.OrderNotificationRecord;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/** 测试用委托通知出口：把状态/成交事件转成通知记录快照按 orderId 保存。 */
final class RecordingNotificationSink implements OrderNotificationSink {

    final Map<Long, OrderNotificationRecord> byOrder = new ConcurrentHashMap<>();

    void clear() {
        byOrder.clear();
    }

    private void putFromOrder(OrderRecord record, byte rejectReason, long updatedAtMicros) {
        byOrder.put(record.orderId, new OrderNotificationRecord(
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
            OrderLaneContext context, OrderRecord record, byte rejectReason, long updatedAtMicros) {
        putFromOrder(record, rejectReason, updatedAtMicros);
    }

    @Override
    public void onOrderStatus(
            OrderLaneContext context, OrderRecord record, byte rejectReason, long updatedAtMicros) {
        putFromOrder(record, rejectReason, updatedAtMicros);
    }

    @Override
    public void onOrderFill(
            OrderLaneContext context,
            OrderRecord record, long fillQuantity, long fillAmount, long updatedAtMicros) {
        putFromOrder(record, RejectReason.NONE.code(), updatedAtMicros);
    }

    @Override
    public void onRequestRejected(
            OrderLaneContext context,
            long orderId, long userId, int symbolId, byte rejectReason, long quantity,
            long submittedAtMicros, long submittedAtNanos, long updatedAtMicros,
            String clientOrderId) {
        byOrder.put(orderId, new OrderNotificationRecord(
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
