package com.exchange.order.slot;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.exchange.order.entrust.OrderService;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

class OrderSlotGroupingTest {

    private static OrderService.EngineSpec spec() {
        return new OrderService.EngineSpec(1_024, 1_024, 0, 1);
    }

    @Test
    void groupsSymbolsBySymbolIdModSlotCount() {
        Map<Integer, OrderService.EngineSpec> specs = new LinkedHashMap<>();
        specs.put(1, spec());
        specs.put(2, spec());
        specs.put(4, spec());
        specs.put(5, spec());

        List<Map<Integer, OrderService.EngineSpec>> grouped =
                OrderSlotGrouping.groupBySlot(specs, 2);

        assertThat(grouped).hasSize(2);
        assertThat(grouped.get(0).keySet()).containsExactly(2, 4);
        assertThat(grouped.get(1).keySet()).containsExactly(1, 5);
    }

    @Test
    void rejectsInvalidSlotCountAndSymbols() {
        assertThatThrownBy(() -> OrderSlotGrouping.groupBySlot(Map.of(), 2))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> OrderSlotGrouping.groupBySlot(
                Map.of(1, spec()), 0))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> OrderSlotGrouping.groupBySlot(
                Map.of(0, spec()), 2))
                .isInstanceOf(IllegalArgumentException.class);
        Map<Integer, OrderService.EngineSpec> missingSpec = new LinkedHashMap<>();
        missingSpec.put(1, null);
        assertThatThrownBy(() -> OrderSlotGrouping.groupBySlot(missingSpec, 2))
                .isInstanceOf(IllegalArgumentException.class);
    }
}
