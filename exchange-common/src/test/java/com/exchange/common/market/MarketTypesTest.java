package com.exchange.common.market;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.HashSet;
import java.util.Set;
import org.junit.jupiter.api.Test;

class MarketTypesTest {

    @Test
    void sideCodesAndOpposite() {
        assertThat(Side.BUY.code()).isEqualTo((byte) 0);
        assertThat(Side.SELL.code()).isEqualTo((byte) 1);
        assertThat(Side.BUY.opposite()).isEqualTo(Side.SELL);
        assertThat(Side.of((byte) 0)).isEqualTo(Side.BUY);
        assertThatThrownBy(() -> Side.of((byte) 9)).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void statusAndReasonCodesAreUnique() {
        Set<Byte> statusCodes = new HashSet<>();
        for (OrderStatus status : OrderStatus.values()) {
            assertThat(statusCodes.add(status.code())).isTrue();
            assertThat(OrderStatus.of(status.code())).isEqualTo(status);
        }
        Set<Byte> reasonCodes = new HashSet<>();
        for (RejectReason reason : RejectReason.values()) {
            assertThat(reasonCodes.add(reason.code())).isTrue();
        }
        assertThat(RejectReason.of((byte) 3)).isEqualTo(RejectReason.INSUFFICIENT_FUNDS);
    }

    @Test
    void eventTypeCodesAreStable() {
        assertThat(EventType.NEW_ORDER).isEqualTo((byte) 1);
        assertThat(EventType.TRADE).isEqualTo((byte) 7);
        assertThat(EventType.SETTLEMENT_ACK).isEqualTo((byte) 11);
    }
}