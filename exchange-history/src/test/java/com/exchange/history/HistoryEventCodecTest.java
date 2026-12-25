package com.exchange.history;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.exchange.common.history.HistoryEvent;
import org.junit.jupiter.api.Test;

class HistoryEventCodecTest {

    @Test
    void roundTripsAllFields() {
        HistoryEvent event = new HistoryEvent();
        event.kind = HistoryEvent.FUNDS;
        event.eventId = 11L;
        event.tsMicros = 22L;
        event.updatedAtMicros = 33L;
        event.orderId = 44L;
        event.userId = 55L;
        event.tradeId = 66L;
        event.takerOrderId = 77L;
        event.makerOrderId = 88L;
        event.price = 99L;
        event.quantity = 111L;
        event.amount = 222L;
        event.filledQuantity = 333L;
        event.remainingQuantity = 444L;
        event.availableAfter = 555L;
        event.frozenAfter = 666L;
        event.symbolId = 7;
        event.accountId = 8;
        event.side = (byte) 1;
        event.status = (byte) 2;
        event.reason = (byte) 3;
        event.op = (byte) 4;
        event.takerSide = (byte) 0;

        byte[] payload = HistoryEventCodec.encode(event);

        assertThat(payload).hasSize(HistoryEventCodec.ENCODED_LENGTH);
        assertThat(HistoryEventCodec.decode(payload)).usingRecursiveComparison().isEqualTo(event);
    }

    @Test
    void rejectsUnknownVersionAndInvalidLength() {
        byte[] payload = HistoryEventCodec.encode(new HistoryEvent());
        byte[] badVersion = payload.clone();
        badVersion[0] = 2;
        assertThatThrownBy(() -> HistoryEventCodec.decode(badVersion))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("version");
        assertThatThrownBy(() -> HistoryEventCodec.decode(new byte[1]))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("length");
        assertThatThrownBy(() -> HistoryEventCodec.decode(null))
                .isInstanceOf(IllegalArgumentException.class);
    }
}
