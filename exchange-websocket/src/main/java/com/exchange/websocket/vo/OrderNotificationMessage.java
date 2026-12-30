package com.exchange.websocket.vo;

import com.exchange.common.market.OrderStatus;
import com.exchange.common.market.RejectReason;
import com.exchange.common.notify.OrderNotificationRecord;
import com.exchange.common.time.HighResClock;
import com.fasterxml.jackson.annotation.JsonInclude;
import java.time.Instant;

/**
 * 服务端推给前端的委托通知消息与用户订阅回执。
 *
 * <p>{@code type} 区分用途：</p>
 * <ul>
 *   <li>{@code orderNotification}：委托状态变更通知，附带基本参数（系统委托号、用户下单指定的
 *       {@code clientOrderId}、交易对、状态、下单数量、成交数量、成交金额、下单失败原因）
 *       与高精度时间戳/延迟；{@code clientOrderId} 用于用户对标同步受理响应与异步通知，
 *       未指定时省略；不再下发成交均价
 *       （前端按 {@code filledAmount / filledQuantity} 与交易对精度自行计算）。
 *       延迟口径：下单到达 Gateway（{@code submittedAtMicros}）→ 状态更新
 *       （{@code updatedAtMicros}）→ 推送用户（{@code notifiedAtMicros}）；
 *       {@code latencyMicros} 为推送时刻减下单时刻，不含历史持久化落库。
 *       时间戳均为高精度 epoch 微秒（非毫秒截断），ISO 字段为对应 UTC 时间；</li>
 *   <li>{@code userSubscribed} / {@code userUnsubscribed}：用户委托通知订阅回执。</li>
 * </ul>
 * 与消息用途无关的字段为 {@code null} 时不会出现在 JSON 中。
 */
@JsonInclude(JsonInclude.Include.NON_NULL)
public record OrderNotificationMessage(
        String type,
        Long userId,
        Long orderId,
        String clientOrderId,
        String symbol,
        String status,
        Long quantity,
        Long filledQuantity,
        Long filledAmount,
        String reason,
        String submittedAt,
        Long submittedAtMicros,
        String updatedAt,
        Long updatedAtMicros,
        String notifiedAt,
        Long notifiedAtMicros,
        Long latencyMicros,
        Long updateLatencyMicros,
        Long notifyLatencyMicros,
        String timestamp) {

    /** 委托状态通知：字段最小集 + 下单/更新/推送高精度时间与延迟，reason 仅 REJECTED 非空。 */
    public static OrderNotificationMessage notification(
            OrderNotificationRecord record, String symbol,
            long notifiedAtMicros, long latencyMicros) {
        if (record == null) {
            throw new IllegalArgumentException("order notification record must not be null");
        }
        String statusName = OrderStatus.of(record.status()).name();
        String reasonName = record.rejectReason() == RejectReason.NONE.code()
                ? null
                : RejectReason.of(record.rejectReason()).name();
        long updatedAtMicros = record.updatedAtMicros();
        long submittedAtMicros = record.submittedAtMicros() > 0L
                ? record.submittedAtMicros()
                : updatedAtMicros;
        long updateLatencyMicros = HighResClock.elapsedMicros(submittedAtMicros, updatedAtMicros);
        long notifyLatencyMicros = HighResClock.elapsedMicros(updatedAtMicros, notifiedAtMicros);
        String clientOrderId = record.clientOrderId() == null || record.clientOrderId().isEmpty()
                ? null
                : record.clientOrderId();
        return new OrderNotificationMessage(
                "orderNotification",
                null,
                record.orderId(),
                clientOrderId,
                symbol,
                statusName,
                record.quantity(),
                record.filledQuantity(),
                record.filledAmount(),
                reasonName,
                HighResClock.isoOfMicros(submittedAtMicros),
                submittedAtMicros,
                HighResClock.isoOfMicros(updatedAtMicros),
                updatedAtMicros,
                HighResClock.isoOfMicros(notifiedAtMicros),
                notifiedAtMicros,
                latencyMicros,
                updateLatencyMicros,
                notifyLatencyMicros,
                null);
    }

    public static OrderNotificationMessage userSubscribed(long userId) {
        return new OrderNotificationMessage(
                "userSubscribed", userId, null, null, null,
                null, null, null, null, null, null, null, null,
                null, null, null, null, null, null, Instant.now().toString());
    }

    public static OrderNotificationMessage userUnsubscribed() {
        return new OrderNotificationMessage(
                "userUnsubscribed", null, null, null, null,
                null, null, null, null, null, null, null, null,
                null, null, null, null, null, null, Instant.now().toString());
    }
}
