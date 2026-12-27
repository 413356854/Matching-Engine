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
}
