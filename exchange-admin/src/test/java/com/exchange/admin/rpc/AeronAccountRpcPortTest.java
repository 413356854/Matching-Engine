package com.exchange.admin.rpc;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import org.junit.jupiter.api.Test;

class AeronAccountRpcPortTest {

    private static AeronAccountRpcPort port(boolean enabled, int slotCount) {
        return new AeronAccountRpcPort(
                enabled, "./target/test-aeron", "aeron:ipc", slotCount, 3_101, 2_100, 1_500L);
    }

    @Test
    void depositIsRoutedByAccountSlot() {
        AeronAccountRpcPort port = port(true, 4);
        assertThat(port.slotCount()).isEqualTo(4);
        assertThat(port.slotOf(1_001L)).isEqualTo(1);
        assertThat(port.slotOf(2_002L)).isEqualTo(2);
        assertThat(port.slotOf(1_008L)).isZero();
        port.close();
    }

    @Test
    void singleSlotDeploymentRoutesEverythingToSlotZero() {
        AeronAccountRpcPort port = port(true, 1);
        assertThat(port.slotOf(1_001L)).isZero();
        assertThat(port.slotOf(2_002L)).isZero();
        port.close();
    }

    @Test
    void disabledChannelFailsFastWithoutConnecting() {
        AeronAccountRpcPort port = port(false, 4);
        assertThatThrownBy(() -> port.deposit(1_001L, 1, 100L))
                .isInstanceOf(AccountRpcUnavailableException.class)
                .hasMessageContaining("已关闭");
        port.close();
    }

    @Test
    void rejectsInvalidSlotCount() {
        assertThatThrownBy(() -> port(true, 0))
                .isInstanceOf(IllegalArgumentException.class);
    }
}
