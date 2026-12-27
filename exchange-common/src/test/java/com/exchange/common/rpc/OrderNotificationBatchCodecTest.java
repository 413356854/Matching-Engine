package com.exchange.common.rpc;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.exchange.common.notify.OrderNotificationRecord;
import java.util.Arrays;
import java.util.List;
import org.junit.jupiter.api.Test;

class OrderNotificationBatchCodecTest {

    private static OrderNotificationRecord record(long orderId, byte status, byte reason) {
        return new OrderNotificationRecord(
                orderId, 101L, 1, status, reason,
                10L, 4L, 400L,
                1_700_000_000_000_000L, 1_700_000_000_000_123L, 1_700_000_000_005_000L);
    }

    @Test
    void roundTripsAllFieldsAndPreservesSlotAndRecords() {
        OrderNotificationRecord first = record(11L, (byte) 0, (byte) 0);
        OrderNotificationRecord second = record(12L, (byte) 4, (byte) 3);

        byte[] payload = OrderNotificationBatchCodec.encode(1, List.of(first, second));

        assertThat(OrderNotificationBatchCodec.isBatch(payload)).isTrue();
        OrderNotificationBatchCodec.Batch batch = OrderNotificationBatchCodec.decode(payload);
        assertThat(batch.slot()).isEqualTo(1);
        assertThat(batch.records()).containsExactly(first, second);
    }

    @Test
    void rejectsEmptyOversizedAndCorruptedBatches() {
        assertThatThrownBy(() -> OrderNotificationBatchCodec.encode(0, List.of()))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> OrderNotificationBatchCodec.encode(
                0, java.util.Collections.nCopies(
                        OrderNotificationBatchCodec.MAX_RECORDS + 1,
                        record(1L, (byte) 0, (byte) 0))))
                .isInstanceOf(IllegalArgumentException.class);

        byte[] payload = OrderNotificationBatchCodec.encode(
                0, List.of(record(1L, (byte) 2, (byte) 0)));
        assertThat(OrderNotificationBatchCodec.isBatch(payload)).isTrue();
        byte[] extra = Arrays.copyOf(payload, payload.length + 1);
        assertThatThrownBy(() -> OrderNotificationBatchCodec.decode(extra))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> OrderNotificationBatchCodec.decode(
                Arrays.copyOf(payload, payload.length - 1)))
                .isInstanceOf(IllegalArgumentException.class);

        byte[] badMagic = payload.clone();
        badMagic[0] = 0;
        assertThat(OrderNotificationBatchCodec.isBatch(badMagic)).isFalse();
        assertThatThrownBy(() -> OrderNotificationBatchCodec.decode(badMagic))
                .isInstanceOf(IllegalArgumentException.class);
    }
}
