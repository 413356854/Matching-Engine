package com.exchange.common.rpc;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.exchange.common.history.FundsOp;
import com.exchange.common.history.FundsFlowRecord;
import java.util.List;
import org.junit.jupiter.api.Test;

class FundsFlowBatchCodecTest {

    private static FundsFlowRecord record(long eventId, byte op) {
        return new FundsFlowRecord(
                eventId, 101L, 1, op, 9L, 0L,
                1_000L, 999_000L, 1_000L, 1_700_000_000_000_000L + eventId);
    }

    @Test
    void roundTripsAllFundsFlowFieldsAndPreservesSlotAndOrder() {
        FundsFlowRecord first = record(1L, FundsOp.FREEZE);
        FundsFlowRecord second = record(2L, FundsOp.SETTLE);

        byte[] payload = FundsFlowBatchCodec.encode(1, List.of(first, second));

        assertThat(FundsFlowBatchCodec.isBatch(payload)).isTrue();
        FundsFlowBatchCodec.Batch batch = FundsFlowBatchCodec.decode(payload);
        assertThat(batch.slot()).isEqualTo(1);
        assertThat(batch.records()).containsExactly(first, second);
        assertThat(payload).hasSize(
                FundsFlowBatchCodec.HEADER_LENGTH + 2 * FundsFlowBatchCodec.RECORD_LENGTH);
    }

    @Test
    void rejectsEmptyInvalidAndCorruptedBatches() {
        assertThatThrownBy(() -> FundsFlowBatchCodec.encode(0, List.of()))
                .isInstanceOf(IllegalArgumentException.class);

        byte[] payload = FundsFlowBatchCodec.encode(0, List.of(record(1L, FundsOp.DEPOSIT)));
        byte[] extra = new byte[payload.length + 1];
        System.arraycopy(payload, 0, extra, 0, payload.length);
        assertThatThrownBy(() -> FundsFlowBatchCodec.decode(extra))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> FundsFlowBatchCodec.decode(
                java.util.Arrays.copyOf(payload, payload.length - 1)))
                .isInstanceOf(IllegalArgumentException.class);
        byte[] wrongMagic = payload.clone();
        wrongMagic[0] ^= 1;
        assertThatThrownBy(() -> FundsFlowBatchCodec.decode(wrongMagic))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("magic");
    }
}
