package com.exchange.order.backup;

import com.exchange.order.matching.engine.MatchingEngine;
import java.util.List;

/**
 * Order Slot 内存记录备份：委托记录集 + 各交易对 matching 订单簿记录集。
 *
 * <p>由备份模式线程从 Order Slot 内存导出，写成备份目录下的明文 JSON 文件。</p>
 */
public record OrderBackupState(
        List<OrderEntry> orders,
        List<MatchingEngine.EngineState> books) {

    public OrderBackupState {
        orders = orders == null ? List.of() : List.copyOf(orders);
        books = books == null ? List.of() : List.copyOf(books);
    }

    /** 活动委托内存记录（与 {@code OrderServiceImpl.orders} 中的 OrderRecord 字段一致）。 */
    public record OrderEntry(
            long orderId,
            long userId,
            int symbolId,
            byte side,
            byte orderType,
            long price,
            long quantity,
            long requestedAmount,
            long filledQuantity,
            long filledAmount,
            byte status,
            int frozenAccountId,
            long frozenRemaining,
            long freezeId,
            long correlationId,
            long createdAtMicros,
            long submittedAtMicros,
            long updatedAtMicros,
            boolean archived,
            String clientOrderId) {

        public OrderEntry {
            clientOrderId = clientOrderId == null ? "" : clientOrderId;
        }
    }
}
