package com.exchange.common.rpc;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.exchange.common.history.TradeHistoryRecord;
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
