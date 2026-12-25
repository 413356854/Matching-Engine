package com.exchange.common.history;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;

class HistoryBatchBufferTest {

    private static final class RecordingBatchSink implements HistorySink {
        final List<List<HistoryEvent>> batches = new ArrayList<>();
        int singleCalls;

        @Override
        public void onBatch(List<HistoryEvent> events) {
            batches.add(new ArrayList<>(events));
        }

        @Override
        public void onTrade(
                long tradeId, int symbolId, long price, long quantity, long amount,
                long takerOrderId, long makerOrderId, byte takerSide, long executedAtMicros) {
            singleCalls++;
        }

        @Override
        public void onOrder(
                long orderId, long userId, int symbolId, byte side, byte status,
                long price, long quantity, long filledQuantity, long remainingQuantity,
                long createdAtMicros, long updatedAtMicros) {
            singleCalls++;
        }

        @Override
        public void onReject(
                long orderId, long userId, int symbolId, byte side, byte reason,
                long price, long quantity, long failedAtMicros) {
            singleCalls++;
        }

        @Override
        public void onFundsFlow(
                long userId, int accountId, byte op, long orderId, long tradeId,
                long amount, long availableAfter, long frozenAfter, long occurredAtMicros) {
            singleCalls++;
        }
    }

    @Test
    void buffersEventsUntilMessageSetBoundaryThenDeliversOneBatch() {
        RecordingBatchSink sink = new RecordingBatchSink();
        HistoryBatchBuffer buffer = new HistoryBatchBuffer(sink);

        buffer.onTrade(11L, 1, 100L, 2L, 200L, 7L, 8L, (byte) 1, 1_000L);
        buffer.onReject(12L, 101L, 1, (byte) 0, (byte) 3, 100L, 4L, 2_000L);
        buffer.onFundsFlow(
                101L, 1, FundsOp.FREEZE, 12L, 0L, 400L, 600L, 400L, 3_000L);
        buffer.onOrder(
                12L, 101L, 1, (byte) 0, (byte) 0, 100L, 4L, 0L, 4L, 2_000L, 3_500L);

        assertThat(buffer.hasPending()).isTrue();
        assertThat(sink.singleCalls).isZero();
        assertThat(sink.batches).isEmpty();

        assertThat(buffer.flushBatch()).isEqualTo(4);
        assertThat(buffer.hasPending()).isFalse();
        assertThat(sink.singleCalls).isZero();
        assertThat(sink.batches).hasSize(1);
        List<HistoryEvent> batch = sink.batches.get(0);
        assertThat(batch).extracting(event -> event.kind).containsExactly(
                HistoryEvent.TRADE, HistoryEvent.REJECT,
                HistoryEvent.FUNDS, HistoryEvent.ORDER);
        assertThat(batch.get(0).tradeId).isEqualTo(11L);
        assertThat(batch.get(0).takerSide).isEqualTo((byte) 1);
        assertThat(batch.get(1).reason).isEqualTo((byte) 3);
        assertThat(batch.get(2).op).isEqualTo(FundsOp.FREEZE);
        assertThat(batch.get(2).availableAfter).isEqualTo(600L);
        assertThat(batch.get(3).updatedAtMicros).isEqualTo(3_500L);

        assertThat(buffer.flushBatch()).isZero();
        assertThat(sink.batches).hasSize(1);
    }

    @Test
    void disabledHistorySinkDoesNotBufferEvents() {
        HistoryBatchBuffer buffer = new HistoryBatchBuffer(HistorySink.NOOP);

        buffer.onTrade(11L, 1, 100L, 2L, 200L, 7L, 8L, (byte) 0, 1_000L);
        buffer.onReject(12L, 101L, 1, (byte) 0, (byte) 3, 100L, 4L, 2_000L);

        assertThat(buffer.enabled()).isFalse();
        assertThat(buffer.hasPending()).isFalse();
        assertThat(buffer.flushBatch()).isZero();
    }
}
