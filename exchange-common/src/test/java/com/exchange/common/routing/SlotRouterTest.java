package com.exchange.common.routing;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import org.junit.jupiter.api.Test;

class SlotRouterTest {

    @Test
    void orderSlotIsStableForSymbol() {
        // 设计文档示例：symbolId 100 -> slot 4（8 slot）
        assertThat(SlotRouter.orderSlot(100, 8)).isEqualTo(4);
        assertThat(SlotRouter.orderSlot(101, 8)).isEqualTo(5);
        assertThat(SlotRouter.orderSlot(107, 8)).isEqualTo(3);
        // 同一交易对永远落同一个 slot
        for (int i = 0; i < 1_000; i++) {
            assertThat(SlotRouter.orderSlot(104, 8)).isEqualTo(0);
        }
        // 单 slot 部署退化为串行
        assertThat(SlotRouter.orderSlot(999, 1)).isEqualTo(0);
    }

    @Test
    void accountSlotIsStableForAccount() {
        assertThat(SlotRouter.accountSlot(10_001L, 8)).isEqualTo(1);
        assertThat(SlotRouter.accountSlot(10_009L, 8)).isEqualTo(1);
        assertThat(SlotRouter.accountSlot(10_008L, 8)).isEqualTo(0);
        assertThat(SlotRouter.accountSlot(Long.MAX_VALUE, 8)).isEqualTo((int) (Long.MAX_VALUE % 8));
        assertThat(SlotRouter.accountSlot(10_001L, 1)).isEqualTo(0);
    }

    @Test
    void rejectsInvalidSlotCount() {
        assertThatThrownBy(() -> SlotRouter.orderSlot(1, 0))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> SlotRouter.accountSlot(1L, SlotRouter.MAX_SLOT_COUNT + 1))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void defaultsAreTwoOrderSlotsAndTwoAccountSlots() {
        assertThat(SlotRouter.DEFAULT_ORDER_SLOT_COUNT).isEqualTo(2);
        assertThat(SlotRouter.DEFAULT_ACCOUNT_SLOT_COUNT).isEqualTo(2);
        assertThat(SlotRouter.orderSlotByPair(100, 2)).isEqualTo(0);
        assertThat(SlotRouter.orderSlot(100, 2)).isEqualTo(0);
        assertThat(SlotRouter.accountSlotByUser(10_001L, 2)).isEqualTo(1);
        assertThat(SlotRouter.accountSlot(10_001L, 2)).isEqualTo(1);
    }
}
