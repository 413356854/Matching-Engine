package com.exchange.order.entrust;

import com.exchange.common.context.OrderLaneContext;
import com.exchange.common.entity.OrderRecord;

/**
 * 委托状态变更通知出口：Order update 线程在 freezeAck、撮合、撤单等更新订单状态后调用。
 *
 * <p>接口只接收订单状态/成交原始值，通知消息（{@code OrderNotificationRecord}）由实现方
 * 自行创建并复用：Aeron 模式下由 {@code AeronOrderServer.SlotAgent} 按 update lane 的当前
 * 入站批次维护可变的 {@code OrderNotificationRecord}——冻结成功/失败时写出该委托的一条
 * 通知消息，同批 taker/maker 成交取出已有消息修改状态为部分成交/完全成交并累加成交量/金额，
 * 非成交状态更新原地覆盖；批次结束直接编码发送到 {@code order-notify-aeron}（默认 Stream 1950）。
 * 调用方（{@code OrderServiceImpl}）不构造任何通知记录对象，也不计算成交均价（均价由前端按
 * {@code filledAmount / filledQuantity} 与交易对精度自行换算）。</p>
 */
public interface OrderNotificationSink {

    OrderNotificationSink NOOP = new OrderNotificationSink() {
        @Override
        public void onOrderCreated(
                OrderLaneContext context,
                OrderRecord record, byte rejectReason, long updatedAtMicros) {
        }

        @Override
        public void onOrderStatus(
                OrderLaneContext context,
                OrderRecord record, byte rejectReason, long updatedAtMicros) {
        }

        @Override
        public void onOrderFill(
                OrderLaneContext context,
                OrderRecord record, long fillQuantity, long fillAmount, long updatedAtMicros) {
        }

        @Override
        public void onRequestRejected(
                OrderLaneContext context,
                long orderId, long userId, int symbolId, byte rejectReason, long quantity,
                long submittedAtMicros, long submittedAtNanos, long updatedAtMicros,
                String clientOrderId) {
        }
    };

    /**
     * 冻结成功或冻结失败：按订单当前状态写出该委托的一条通知消息（NEW 或 REJECTED）。
     * 实现方负责创建/更新本批次该委托的通知消息。
     */
    void onOrderCreated(
            OrderLaneContext context,
            OrderRecord record, byte rejectReason, long updatedAtMicros);

    /**
     * 非成交状态更新（拒单/撤单/尘量关闭/无成交 IOC 取消等）：复用同 orderId 已有通知消息
     * 原地更新状态、成交量/金额与更新时间；没有已有消息时新建一条。
     */
    void onOrderStatus(
            OrderLaneContext context,
            OrderRecord record, byte rejectReason, long updatedAtMicros);

    /**
     * 成交事件（taker/maker）：取出当前批次已有通知消息复用并累加成交数量/成交金额、
     * 修改状态（PARTIALLY_FILLED/FILLED）与更新时间；若当前批次没有该委托的
     * 通知消息（跨批次挂单等），则按订单当前累计状态新建一条。
     */
    void onOrderFill(
            OrderLaneContext context,
            OrderRecord record, long fillQuantity, long fillAmount, long updatedAtMicros);

    /**
     * 无法形成 {@link OrderRecord} 的请求级拒单（下单校验失败、撤单拒绝等）：直接传原始字段，
     * 由实现方写出 REJECTED 通知消息。{@code clientOrderId} 为用户下单时指定的值（无则空串），
     * 用于用户侧下单对标。
     */
    void onRequestRejected(
            OrderLaneContext context,
            long orderId, long userId, int symbolId, byte rejectReason, long quantity,
            long submittedAtMicros, long submittedAtNanos, long updatedAtMicros,
            String clientOrderId);
}
