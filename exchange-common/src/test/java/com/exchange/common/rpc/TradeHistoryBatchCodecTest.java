package com.exchange.common.rpc;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.exchange.common.history.TradeHistoryRecord;
import com.exchange.common.history.TradeHistoryRecordPool;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;

class TradeHistoryBatchCodecTest {

    private static TradeHistoryRecord record(long tradeId, long price, long quantity) {
        return new TradeHistoryRecord(
                tradeId, 1, price, quantity, price * quantity,
                20L, 10L, (byte) 0, 1_700_000_000_000_000L + tradeId);
    }

    @Test
    void roundTripsAllTradeFieldsAndPreservesSlotAndOrder() {
        TradeHistoryRecord first = record(11L, 100L, 4L);
        TradeHistoryRecord second = record(12L, 99L, 6L);

        byte[] payload = TradeHistoryBatchCodec.encode(3, List.of(first, second));

        assertThat(TradeHistoryBatchCodec.isBatch(payload)).isTrue();
        TradeHistoryBatchCodec.Batch batch = TradeHistoryBatchCodec.decode(payload);
        assertThat(batch.slot()).isEqualTo(3);
        assertThat(batch.records()).containsExactly(first, second);
        assertThat(payload).hasSize(
                TradeHistoryBatchCodec.HEADER_LENGTH + 2 * TradeHistoryBatchCodec.RECORD_LENGTH);
    }

    @Test
    void decodeIntoReusesPooledRecordsAcrossBatches() {
        TradeHistoryRecordPool pool = new TradeHistoryRecordPool(4);
        List<TradeHistoryRecord> out = new ArrayList<>();
        TradeHistoryRecord first = record(11L, 100L, 4L);
        TradeHistoryRecord second = record(12L, 99L, 6L);
        byte[] payload = TradeHistoryBatchCodec.encode(1, List.of(first, second));

        int slot = TradeHistoryBatchCodec.decodeInto(payload, out, pool);
        assertThat(slot).isEqualTo(1);
        assertThat(out).containsExactly(first, second);
        assertThat(pool.used()).isEqualTo(2);
        TradeHistoryRecord pooledFirst = out.get(0);

        pool.reset();
        out.clear();
        TradeHistoryRecord third = record(13L, 98L, 5L);
        byte[] next = TradeHistoryBatchCodec.encode(0, List.of(third));
        assertThat(TradeHistoryBatchCodec.decodeInto(next, out, pool)).isZero();
        assertThat(out).hasSize(1);
        assertThat(out.get(0)).isSameAs(pooledFirst);
        assertThat(out.get(0)).isEqualTo(third);

        out.add(new TradeHistoryRecord());
        assertThatThrownBy(() -> TradeHistoryBatchCodec.decodeInto(
                new byte[] {1, 2, 3}, out, pool))
                .isInstanceOf(IllegalArgumentException.class);
        assertThat(out).isEmpty();
    }

    @Test
    void encodeIntoReusesTargetBufferAndMatchesEncodeByteForByte() {
        TradeHistoryRecord first = record(11L, 100L, 4L);
        TradeHistoryRecord second = record(12L, 99L, 6L);
        TradeHistoryRecord third = record(13L, 98L, 5L);
        List<TradeHistoryRecord> records = List.of(first, second, third);
        byte[] expected = TradeHistoryBatchCodec.encode(2, List.of(second, third));
        int needed = TradeHistoryBatchCodec.encodedLength(2);
        assertThat(needed).isEqualTo(expected.length);
        assertThat(TradeHistoryBatchCodec.MAX_ENVELOPE_LENGTH)
                .isEqualTo(TradeHistoryBatchCodec.encodedLength(
                        TradeHistoryBatchCodec.MAX_RECORDS));
        byte[] buffer = new byte[needed + 4];
        java.util.Arrays.fill(buffer, (byte) 0x5A);

        int length = TradeHistoryBatchCodec.encode(2, records, 1, 3, buffer);

        assertThat(length).isEqualTo(expected.length);
        assertThat(java.util.Arrays.copyOf(buffer, length)).isEqualTo(expected);
        assertThat(buffer[length]).isEqualTo((byte) 0x5A);
        TradeHistoryBatchCodec.Batch decoded =
                TradeHistoryBatchCodec.decode(java.util.Arrays.copyOf(buffer, length));
        assertThat(decoded.slot()).isEqualTo(2);
        assertThat(decoded.records()).containsExactly(second, third);

        assertThatThrownBy(() -> TradeHistoryBatchCodec.encode(
                2, records, 1, 3, new byte[length - 1]))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("too small");
        assertThatThrownBy(() -> TradeHistoryBatchCodec.encode(2, records, 1, 3, null))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("too small");
        assertThatThrownBy(() -> TradeHistoryBatchCodec.encode(
                -1, records, 1, 3, buffer))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> TradeHistoryBatchCodec.encode(
                2, null, 1, 3, buffer))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> TradeHistoryBatchCodec.encode(
                2, records, -1, 2, buffer))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> TradeHistoryBatchCodec.encode(
                2, records, 2, 1, buffer))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> TradeHistoryBatchCodec.encode(
                2, records, 0, 4, buffer))
                .isInstanceOf(IllegalArgumentException.class);
        List<TradeHistoryRecord> tooMany = java.util.Collections.nCopies(
                TradeHistoryBatchCodec.MAX_RECORDS + 1, first);
        assertThatThrownBy(() -> TradeHistoryBatchCodec.encode(
                2, tooMany, 0, tooMany.size(),
                new byte[TradeHistoryBatchCodec.MAX_ENVELOPE_LENGTH]))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("exceeds");
    }

    @Test
    void rejectsEmptyInvalidAndCorruptedBatches() {
        assertThatThrownBy(() -> TradeHistoryBatchCodec.encode(0, List.of()))
                .isInstanceOf(IllegalArgumentException.class);

        byte[] payload = TradeHistoryBatchCodec.encode(0, List.of(record(1L, 100L, 1L)));
        byte[] extra = new byte[payload.length + 1];
        System.arraycopy(payload, 0, extra, 0, payload.length);
        assertThatThrownBy(() -> TradeHistoryBatchCodec.decode(extra))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> TradeHistoryBatchCodec.decode(
                java.util.Arrays.copyOf(payload, payload.length - 1)))
                .isInstanceOf(IllegalArgumentException.class);
        byte[] wrongMagic = payload.clone();
        wrongMagic[0] ^= 1;
        assertThatThrownBy(() -> TradeHistoryBatchCodec.decode(wrongMagic))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("magic");
    }

    @Test
    void lengthAwareDecodeIntoIgnoresReusedBufferTail() {
        TradeHistoryRecord first = record(11L, 100L, 4L);
        TradeHistoryRecord second = record(12L, 99L, 6L);
        byte[] encoded = TradeHistoryBatchCodec.encode(3, List.of(first, second));
        byte[] buffer = new byte[TradeHistoryBatchCodec.MAX_ENVELOPE_LENGTH];
        System.arraycopy(encoded, 0, buffer, 0, encoded.length);
        java.util.Arrays.fill(buffer, encoded.length, encoded.length + 16, (byte) 0x5A);
        TradeHistoryRecordPool pool = new TradeHistoryRecordPool(4);
        List<TradeHistoryRecord> out = new ArrayList<>();

        int slot = TradeHistoryBatchCodec.decodeInto(buffer, encoded.length, out, pool);

        assertThat(slot).isEqualTo(3);
        assertThat(out).containsExactly(first, second);
        pool.reset();
        assertThatThrownBy(() -> TradeHistoryBatchCodec.decodeInto(
                buffer, encoded.length - 1, out, pool))
                .isInstanceOf(IllegalArgumentException.class);
        assertThat(out).isEmpty();
    }
}
