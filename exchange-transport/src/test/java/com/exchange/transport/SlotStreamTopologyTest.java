package com.exchange.transport;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import org.junit.jupiter.api.Test;

class SlotStreamTopologyTest {

    @Test
    void defaultLayoutHasSeparateInsertAndUpdateQueuesPerOrderSlot() {
        SlotStreamTopology topology = SlotStreamTopology.defaults();
        assertThat(topology.orderSlotCount()).isEqualTo(2);
        assertThat(topology.accountSlotCount()).isEqualTo(2);
        for (int slot = 0; slot < 2; slot++) {
            assertThat(topology.orderInsertStream(slot)).isEqualTo(1_000 + slot);
            assertThat(topology.orderUpdateStream(slot)).isEqualTo(1_200 + slot);
            assertThat(topology.orderInsertStream(slot))
                    .isNotEqualTo(topology.orderUpdateStream(slot));
            assertThat(topology.orderReplyStream(slot)).isEqualTo(1_100 + slot);
            assertThat(topology.orderHistoryStream(slot)).isEqualTo(1_300 + slot);
            assertThat(topology.orderTradeStream(slot)).isEqualTo(1_400 + slot);
            assertThat(topology.accountRequestStream(slot)).isEqualTo(2_000 + slot);
            assertThat(topology.accountReplyStream(slot)).isEqualTo(2_100 + slot);
        }
        assertThat(topology.orderInsertStreams())
                .containsExactly(1_000, 1_001);
        assertThat(topology.orderUpdateStreams())
                .containsExactly(1_200, 1_201);
        assertThat(topology.orderHistoryStreams())
                .containsExactly(1_300, 1_301);
        assertThat(topology.orderTradeStreams())
                .containsExactly(1_400, 1_401);
        assertThat(topology.accountRequestStreams())
                .containsExactly(2_000, 2_001);
        assertThat(topology.orderSubmitWalStream()).isEqualTo(3_000);
        assertThat(topology.orderFreezeAckWalStream()).isEqualTo(3_001);
        assertThat(topology.accountFreezeWalStream()).isEqualTo(3_100);
        assertThat(topology.accountSettleWalStream()).isEqualTo(3_101);
        assertThat(topology.accountFundsStream()).isEqualTo(1_600);
        assertThat(topology.marketDataStream()).isEqualTo(1_700);
        assertThat(topology.orderBookStream()).isEqualTo(1_800);
        assertThat(topology.klineStream()).isEqualTo(1_900);
        assertThat(topology.orderSettleAckStream()).isEqualTo(3_102);
        assertThat(topology.orderNotifyStream()).isEqualTo(1_950);
        assertThat(topology.singleSlot()).isFalse();
    }

    @Test
    void singleSlotCompatibilityLayoutKeepsLegacyInsertAndReplyIds() {
        SlotStreamTopology topology = SlotStreamTopology.single(1_001, 1_007, 1_002, 1_003);
        assertThat(topology.singleSlot()).isTrue();
        assertThat(topology.orderInsertStream(0)).isEqualTo(1_001);
        assertThat(topology.orderUpdateStream(0)).isEqualTo(1_200);
        assertThat(topology.orderReplyStream(0)).isEqualTo(1_007);
        assertThat(topology.orderHistoryStream(0)).isEqualTo(1_300);
        assertThat(topology.orderTradeStream(0)).isEqualTo(1_400);
        assertThat(topology.accountRequestStream(0)).isEqualTo(1_002);
        assertThat(topology.accountReplyStream(0)).isEqualTo(1_003);
    }

    @Test
    void sixAndTenArgumentCompatibilityConstructorsDefaultUpdateBaseTo1200() {
        SlotStreamTopology six = new SlotStreamTopology(2, 1_000, 1_100, 2, 2_000, 2_100);
        assertThat(six.orderInsertStreams()).containsExactly(1_000, 1_001);
        assertThat(six.orderUpdateStreams()).containsExactly(1_200, 1_201);
        SlotStreamTopology ten = new SlotStreamTopology(
                2, 1_000, 1_100, 2, 2_000, 2_100, 3_000, 3_001, 3_100, 3_101);
        assertThat(ten.orderUpdateStream(1)).isEqualTo(1_201);
        assertThat(six.orderTradeStream(1)).isEqualTo(1_401);
    }

    @Test
    void rejectsSlotOutOfRangeForBothOrderQueues() {
        SlotStreamTopology topology = SlotStreamTopology.defaults();
        assertThatThrownBy(() -> topology.orderInsertStream(2))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> topology.orderUpdateStream(-1))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> topology.accountReplyStream(-1))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void rejectsOverlappingInsertUpdateOrReplyStreamRanges() {
        assertThatThrownBy(() -> new SlotStreamTopology(8, 1_000, 1_004, 8, 2_000, 2_100))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("overlap");
        assertThatThrownBy(() -> topology(
                4, 1_000, 1_002, 1_100, 4, 2_000, 2_100, 3_000, 3_001, 3_100, 3_101))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("order insert")
                .hasMessageContaining("order update");
        assertThatThrownBy(() -> topology(
                4, 1_000, 1_200, 1_202, 4, 2_000, 2_100, 3_000, 3_001, 3_100, 3_101))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("order update")
                .hasMessageContaining("order reply");
        assertThatThrownBy(() -> topology(
                4, 1_000, 1_200, 1_100, 4, 2_000, 2_100, 1_000, 3_001, 3_100, 3_101))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("order insert")
                .hasMessageContaining("order submit wal");
        assertThatThrownBy(() -> topology(
                4, 1_000, 1_201, 1_100, 4, 2_000, 2_100, 3_000, 1_203, 3_100, 3_101))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("order update")
                .hasMessageContaining("order freeze-ack wal");
        assertThatThrownBy(() -> new SlotStreamTopology(
                4, 1_000, 1_200, 1_100, 1_300, 1_400,
                2, 2_000, 2_100, 3_000, 3_001, 3_100, 3_101, 1_400))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("order trade")
                .hasMessageContaining("account funds");
        assertThatThrownBy(() -> new SlotStreamTopology(
                4, 1_000, 1_200, 1_100, 1_300, 1_400,
                2, 2_000, 2_100, 3_000, 3_001, 3_100, 3_101, 1_600, 1_401))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("order trade")
                .hasMessageContaining("market data");
        assertThatThrownBy(() -> new SlotStreamTopology(
                4, 1_000, 1_200, 1_100, 1_300, 1_400,
                2, 2_000, 2_100, 3_000, 3_001, 3_100, 3_101, 1_600, 1_700, 1_700))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("market data")
                .hasMessageContaining("order book");
    }

    @Test
    void rejectsInvalidSlotCountAndZeroBases() {
        assertThatThrownBy(() -> new SlotStreamTopology(0, 1_000, 1_100, 8, 2_000, 2_100))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> topology(
                4, 1_000, 0, 1_100, 4, 2_000, 2_100, 3_000, 3_001, 3_100, 3_101))
                .isInstanceOf(IllegalArgumentException.class);
    }

    private static SlotStreamTopology topology(
            int orderSlots, int insertBase, int updateBase, int replyBase,
            int accountSlots, int accountRequestBase, int accountReplyBase,
            int orderSubmitWal, int orderFreezeAckWal,
            int accountFreezeWal, int accountSettleWal) {
        return new SlotStreamTopology(
                orderSlots, insertBase, updateBase, replyBase,
                accountSlots, accountRequestBase, accountReplyBase,
                orderSubmitWal, orderFreezeAckWal, accountFreezeWal, accountSettleWal);
    }
}
