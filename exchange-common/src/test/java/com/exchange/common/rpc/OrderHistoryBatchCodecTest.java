package com.exchange.common.rpc;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.exchange.common.history.OrderHistoryRecord;
import com.exchange.common.history.OrderHistoryRecordPool;
import java.util.ArrayList;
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
    void decodeIntoReusesPooledRecordsAcrossBatches() {
        OrderHistoryRecordPool pool = new OrderHistoryRecordPool(4);
        List<OrderHistoryRecord> out = new ArrayList<>();
        OrderHistoryRecord first = record(11L, 10L, 0L, (byte) 2);
        OrderHistoryRecord second = record(12L, 4L, 6L, (byte) 3);
        byte[] payload = OrderHistoryBatchCodec.encode(1, List.of(first, second));

        int slot = OrderHistoryBatchCodec.decodeInto(payload, out, pool);
        assertThat(slot).isEqualTo(1);
        assertThat(out).containsExactly(first, second);
        assertThat(pool.used()).isEqualTo(2);
        OrderHistoryRecord pooledFirst = out.get(0);

        pool.reset();
        out.clear();
        OrderHistoryRecord third = record(13L, 2L, 8L, (byte) 3);
        byte[] next = OrderHistoryBatchCodec.encode(0, List.of(third));
        assertThat(OrderHistoryBatchCodec.decodeInto(next, out, pool)).isZero();
        assertThat(out).hasSize(1);
        assertThat(out.get(0)).isSameAs(pooledFirst);
        assertThat(out.get(0)).isEqualTo(third);

        out.add(new OrderHistoryRecord());
        assertThatThrownBy(() -> OrderHistoryBatchCodec.decodeInto(
                new byte[] {1, 2, 3}, out, pool))
                .isInstanceOf(IllegalArgumentException.class);
        assertThat(out).isEmpty();
    }

    @Test
    void encodeIntoReusesTargetBufferAndMatchesEncodeByteForByte() {
        OrderHistoryRecord first = record(11L, 10L, 0L, (byte) 2);
        OrderHistoryRecord second = record(12L, 4L, 6L, (byte) 3);
        OrderHistoryRecord third = record(13L, 2L, 8L, (byte) 3);
        List<OrderHistoryRecord> records = List.of(first, second, third);
        byte[] expected = OrderHistoryBatchCodec.encode(2, List.of(second, third));
        int needed = OrderHistoryBatchCodec.encodedLength(2);
        assertThat(needed).isEqualTo(expected.length);
        assertThat(OrderHistoryBatchCodec.MAX_ENVELOPE_LENGTH)
                .isEqualTo(OrderHistoryBatchCodec.encodedLength(
                        OrderHistoryBatchCodec.MAX_RECORDS));
        byte[] buffer = new byte[needed + 4];
        java.util.Arrays.fill(buffer, (byte) 0x5A);

        int length = OrderHistoryBatchCodec.encode(2, records, 1, 3, buffer);

        assertThat(length).isEqualTo(expected.length);
        assertThat(java.util.Arrays.copyOf(buffer, length)).isEqualTo(expected);
        assertThat(buffer[length]).isEqualTo((byte) 0x5A);
        OrderHistoryBatchCodec.Batch decoded =
                OrderHistoryBatchCodec.decode(java.util.Arrays.copyOf(buffer, length));
        assertThat(decoded.slot()).isEqualTo(2);
        assertThat(decoded.records()).containsExactly(second, third);

        assertThatThrownBy(() -> OrderHistoryBatchCodec.encode(
                2, records, 1, 3, new byte[length - 1]))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("too small");
        assertThatThrownBy(() -> OrderHistoryBatchCodec.encode(2, records, 1, 3, null))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("too small");
        assertThatThrownBy(() -> OrderHistoryBatchCodec.encode(
                -1, records, 1, 3, buffer))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> OrderHistoryBatchCodec.encode(
                2, null, 1, 3, buffer))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> OrderHistoryBatchCodec.encode(
                2, records, -1, 2, buffer))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> OrderHistoryBatchCodec.encode(
                2, records, 2, 1, buffer))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> OrderHistoryBatchCodec.encode(
                2, records, 0, 4, buffer))
                .isInstanceOf(IllegalArgumentException.class);
        List<OrderHistoryRecord> tooMany = java.util.Collections.nCopies(
                OrderHistoryBatchCodec.MAX_RECORDS + 1, first);
        assertThatThrownBy(() -> OrderHistoryBatchCodec.encode(
                2, tooMany, 0, tooMany.size(),
                new byte[OrderHistoryBatchCodec.MAX_ENVELOPE_LENGTH]))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("exceeds");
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
