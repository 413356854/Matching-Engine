package com.exchange.common.rpc;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.exchange.common.history.OrderHistoryRecord;
import java.util.List;
import org.junit.jupiter.api.Test;

class OrderHistoryBatchCodecTest {

    private static OrderHistoryRecord record(long orderId, long filled, long remaining, byte status) {
        return new OrderHistoryRecord(
                orderId, 101L, 1, (byte) 0, status,
                100L, filled + remaining, filled, remaining,
                1_700_000_000_000_000L, 1_700_000_000_005_000L);
    }

    @Test
    void roundTripsAllFieldsAndPreservesSlotAndOrder() {
        OrderHistoryRecord first = record(11L, 10L, 0L, (byte) 2);
        OrderHistoryRecord second = record(12L, 4L, 6L, (byte) 3);

        byte[] payload = OrderHistoryBatchCodec.encode(3, List.of(first, second));

        assertThat(OrderHistoryBatchCodec.isBatch(payload)).isTrue();
        OrderHistoryBatchCodec.Batch batch = OrderHistoryBatchCodec.decode(payload);
        assertThat(batch.slot()).isEqualTo(3);
        assertThat(batch.records()).containsExactly(first, second);
    }

    @Test
    void rejectsEmptyOversizedAndCorruptedBatches() {
        assertThatThrownBy(() -> OrderHistoryBatchCodec.encode(0, List.of()))
                .isInstanceOf(IllegalArgumentException.class);

        byte[] payload = OrderHistoryBatchCodec.encode(
                0, List.of(record(1L, 1L, 0L, (byte) 2)));
        byte[] extra = new byte[payload.length + 1];
        System.arraycopy(payload, 0, extra, 0, payload.length);
        assertThatThrownBy(() -> OrderHistoryBatchCodec.decode(extra))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> OrderHistoryBatchCodec.decode(
                java.util.Arrays.copyOf(payload, payload.length - 1)))
                .isInstanceOf(IllegalArgumentException.class);
    }
}
