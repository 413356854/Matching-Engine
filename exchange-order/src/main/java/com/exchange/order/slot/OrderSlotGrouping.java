package com.exchange.order.slot;

import com.exchange.common.routing.SlotRouter;
import com.exchange.order.entrust.OrderService;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * 按 {@code symbolId mod slotCount} 把交易对分组到 Order Slot（Order 进程与 Aeron Order Slot Worker 共用）。
 */
public final class OrderSlotGrouping {

    private OrderSlotGrouping() {
    }

    /**
     * @param engineSpecs 每个交易对的撮合引擎容量；必须为正的 symbolId
     * @param slotCount   Order Slot 数（&gt;= 1）
     * @return 下标为 Slot 的有序 Map（List 长度 = slotCount，每个 Map 按输入顺序保存该 Slot 的交易对）
     */
    public static List<Map<Integer, OrderService.EngineSpec>> groupBySlot(
            Map<Integer, OrderService.EngineSpec> engineSpecs, int slotCount) {
        if (engineSpecs == null || engineSpecs.isEmpty()) {
            throw new IllegalArgumentException("engineSpecs must not be empty");
        }
        SlotRouter.checkSlotCount(slotCount);
        List<Map<Integer, OrderService.EngineSpec>> grouped = new ArrayList<>(slotCount);
        for (int slot = 0; slot < slotCount; slot++) {
            grouped.add(new LinkedHashMap<>());
        }
        for (Map.Entry<Integer, OrderService.EngineSpec> entry : engineSpecs.entrySet()) {
            int symbolId = entry.getKey() == null ? 0 : entry.getKey();
            if (symbolId <= 0) {
                throw new IllegalArgumentException("invalid symbolId: " + entry.getKey());
            }
            if (entry.getValue() == null) {
                throw new IllegalArgumentException("missing engine spec for symbolId " + symbolId);
            }
            grouped.get(SlotRouter.orderSlot(symbolId, slotCount)).put(symbolId, entry.getValue());
        }
        return grouped;
    }
}
