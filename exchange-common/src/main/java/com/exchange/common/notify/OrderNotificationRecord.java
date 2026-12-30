package com.exchange.common.notify;

import com.exchange.common.entity.OrderRecord;
import java.util.Objects;

/**
 * 委托状态变更通知消息：既是 Order update 线程当前批次内可复用/累加的通知缓存，
 * 也是委托通知队列（默认 Stream 1950）的线格式元素。
 *
 * <p>冻结成功/失败时写出一条通知消息；同一批次内 taker/maker 成交直接取出已有消息修改状态
 * （PARTIALLY_FILLED/FILLED）、累加成交数量与成交金额并更新状态/时间，不再为每条事件新建
 * 记录；批次结束后由 {@code OrderNotificationBatchCodec} 直接读取本批消息编码发送。Order
 * 侧按 lane 复用本类实例（{@link #reset} 覆盖字段），消费端解码得到独立实例，只读使用。</p>
 *
 * <p>字段只保留委托通知所需的最小集合：委托标识/归属、状态、下单数量、成交数量、
 * 成交金额、下单失败原因、用户下单时指定的 {@code clientOrderId} 与时间戳。
 * {@code filledAmount} 为累计成交金额（均价由前端按
 * {@code filledAmount / filledQuantity} 与交易对精度自行换算，不在通知消息中下发）；
 * {@code rejectReason} 仅在 {@code status=REJECTED} 时非 {@code NONE}。通知为 best-effort
 * 实时消息，不持久化，不进入 WAL / history 链路。</p>
 *
 * <p>{@code clientOrderId} 为下单请求中用户指定的客户端订单号（未指定为空串），
 * 与系统分配的 {@code orderId} 一起下发，供用户对标同步响应与异步通知。</p>
 *
 * <p>{@code submittedAtMicros} 为用户下单到达 Gateway 的高精度 epoch 微秒时间戳（随请求
 * 贯穿 WAL → Order → 通知）；{@code submittedAtNanos} 为 Gateway 入口捕获的单调
 * {@code System.nanoTime()}（同主机跨进程可直接相减得到高精度延迟，不依赖各进程墙钟锚点）；
 * {@code updatedAtMicros} 为本次委托状态更新的高精度 epoch 微秒时间戳；最终推送延迟由
 * websocket 推送时刻减去 {@code submittedAtMicros}/{@code submittedAtNanos} 得到。</p>
 */
public final class OrderNotificationRecord {

    private long orderId;
    private long userId;
    private int symbolId;
    private byte status;
    private byte rejectReason;
    private long quantity;
    private long filledQuantity;
    private long filledAmount;
    private long submittedAtMicros;
    private long submittedAtNanos;
    private long updatedAtMicros;
    private String clientOrderId = "";

    /** 供 Order 侧按 lane 池化复用的空实例；使用前必须调用 {@link #reset}。 */
    public OrderNotificationRecord() {
    }

    public OrderNotificationRecord(
            long orderId,
            long userId,
            int symbolId,
            byte status,
            byte rejectReason,
            long quantity,
            long filledQuantity,
            long filledAmount,
            long submittedAtMicros,
            long submittedAtNanos,
            long updatedAtMicros) {
        reset(orderId, userId, symbolId, status, rejectReason, quantity,
                filledQuantity, filledAmount, submittedAtMicros, submittedAtNanos, updatedAtMicros,
                "");
    }

    public OrderNotificationRecord(
            long orderId,
            long userId,
            int symbolId,
            byte status,
            byte rejectReason,
            long quantity,
            long filledQuantity,
            long filledAmount,
            long submittedAtMicros,
            long submittedAtNanos,
            long updatedAtMicros,
            String clientOrderId) {
        reset(orderId, userId, symbolId, status, rejectReason, quantity,
                filledQuantity, filledAmount, submittedAtMicros, submittedAtNanos, updatedAtMicros,
                clientOrderId);
    }

    /** 覆盖全部字段（Order 侧池化复用；编码完成后即可在下一批复用）；clientOrderId 置空串。 */
    public OrderNotificationRecord reset(
            long orderId,
            long userId,
            int symbolId,
            byte status,
            byte rejectReason,
            long quantity,
            long filledQuantity,
            long filledAmount,
            long submittedAtMicros,
            long submittedAtNanos,
            long updatedAtMicros) {
        return reset(orderId, userId, symbolId, status, rejectReason, quantity,
                filledQuantity, filledAmount, submittedAtMicros, submittedAtNanos, updatedAtMicros,
                "");
    }

    /** 覆盖全部字段（Order 侧池化复用；编码完成后即可在下一批复用）。 */
    public OrderNotificationRecord reset(
            long orderId,
            long userId,
            int symbolId,
            byte status,
            byte rejectReason,
            long quantity,
            long filledQuantity,
            long filledAmount,
            long submittedAtMicros,
            long submittedAtNanos,
            long updatedAtMicros,
            String clientOrderId) {
        this.orderId = orderId;
        this.userId = userId;
        this.symbolId = symbolId;
        this.status = status;
        this.rejectReason = rejectReason;
        this.quantity = quantity;
        this.filledQuantity = filledQuantity;
        this.filledAmount = filledAmount;
        this.submittedAtMicros = submittedAtMicros;
        this.submittedAtNanos = submittedAtNanos;
        this.updatedAtMicros = updatedAtMicros;
        this.clientOrderId = clientOrderId == null ? "" : clientOrderId;
        return this;
    }

    /** 成交复用：累加本次成交量/成交金额，更新状态（PARTIALLY_FILLED/FILLED）与更新时间。 */
    public void applyFill(
            long fillQuantity,
            long fillAmount,
            byte newStatus,
            long updatedAtMicros) {
        this.filledQuantity += fillQuantity;
        this.filledAmount += fillAmount;
        this.status = newStatus;
        this.rejectReason = 0;
        this.updatedAtMicros = updatedAtMicros;
    }

    /** 按订单当前累计状态原地更新已有通知消息（非成交事件）：复用对象、不新建条目。 */
    public void overwriteFromOrder(
            OrderRecord record,
            byte rejectReason,
            long updatedAtMicros) {
        this.status = record.status;
        this.rejectReason = rejectReason;
        this.filledQuantity = record.filledQuantity;
        this.filledAmount = record.filledAmount;
        this.updatedAtMicros = updatedAtMicros;
        if (record.clientOrderId != null) {
            this.clientOrderId = record.clientOrderId;
        }
    }

    public long orderId() {
        return orderId;
    }

    public long userId() {
        return userId;
    }

    public int symbolId() {
        return symbolId;
    }

    public byte status() {
        return status;
    }

    public byte rejectReason() {
        return rejectReason;
    }

    public long quantity() {
        return quantity;
    }

    public long filledQuantity() {
        return filledQuantity;
    }

    public long filledAmount() {
        return filledAmount;
    }

    public long submittedAtMicros() {
        return submittedAtMicros;
    }

    public long submittedAtNanos() {
        return submittedAtNanos;
    }

    public long updatedAtMicros() {
        return updatedAtMicros;
    }

    public String clientOrderId() {
        return clientOrderId;
    }

    @Override
    public boolean equals(Object other) {
        if (this == other) {
            return true;
        }
        if (!(other instanceof OrderNotificationRecord that)) {
            return false;
        }
        return orderId == that.orderId
                && userId == that.userId
                && symbolId == that.symbolId
                && status == that.status
                && rejectReason == that.rejectReason
                && quantity == that.quantity
                && filledQuantity == that.filledQuantity
                && filledAmount == that.filledAmount
                && submittedAtMicros == that.submittedAtMicros
                && submittedAtNanos == that.submittedAtNanos
                && updatedAtMicros == that.updatedAtMicros
                && Objects.equals(clientOrderId, that.clientOrderId);
    }

    @Override
    public int hashCode() {
        return Objects.hash(orderId, userId, symbolId, status, rejectReason, quantity,
                filledQuantity, filledAmount, submittedAtMicros,
                submittedAtNanos, updatedAtMicros, clientOrderId);
    }

    @Override
    public String toString() {
        return "OrderNotificationRecord{"
                + "orderId=" + orderId
                + ", userId=" + userId
                + ", symbolId=" + symbolId
                + ", status=" + status
                + ", rejectReason=" + rejectReason
                + ", quantity=" + quantity
                + ", filledQuantity=" + filledQuantity
                + ", filledAmount=" + filledAmount
                + ", submittedAtMicros=" + submittedAtMicros
                + ", submittedAtNanos=" + submittedAtNanos
                + ", updatedAtMicros=" + updatedAtMicros
                + ", clientOrderId='" + clientOrderId + '\''
                + '}';
    }
}
