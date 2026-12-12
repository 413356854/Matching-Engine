package com.exchange.order.wal;

import static org.assertj.core.api.Assertions.assertThat;

import com.exchange.common.market.Side;
import com.exchange.order.matching.TradeRecorder;
import com.exchange.order.matching.engine.MatchingEngine;
import com.exchange.wal.SnapshotStore;
import com.exchange.wal.WalConfig;
import com.exchange.wal.WalRecovery;
import com.exchange.wal.WalRecord;
import com.exchange.wal.WalWriter;
import java.nio.file.Path;
import java.util.Arrays;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class OrderWalRecoveryTest {

    @TempDir
    Path tempDir;

    @Test
    void snapshotPlusWalReplayRestoresOrderBook() throws Exception {
        TradeRecorder trades = new TradeRecorder();
        OrderStateMachine original = new OrderStateMachine(1, 1024, 1024, trades);
        Path walDir = tempDir.resolve("order-wal");
        SnapshotStore snapshots = new SnapshotStore(tempDir.resolve("order-snapshot"), 1);
        WalConfig config = new WalConfig(8192, 64, 0L, 4096);

        long sequence = 1L;
        try (WalWriter writer = new WalWriter(walDir, 1, config)) {
            sequence = append(writer, original, sequence,
                    OrderStateMachine.EVENT_NEW_ORDER,
                    OrderStateMachine.encodeNewOrder(1L, 10L, 100L, 10L, Side.BUY.code()));
            sequence = append(writer, original, sequence,
                    OrderStateMachine.EVENT_NEW_ORDER,
                    OrderStateMachine.encodeNewOrder(2L, 20L, 101L, 10L, Side.SELL.code()));
            sequence = append(writer, original, sequence,
                    OrderStateMachine.EVENT_NEW_ORDER,
                    OrderStateMachine.encodeNewOrder(3L, 30L, 99L, 5L, Side.BUY.code()));

            snapshots.write(original.lastSequence(), 3L, original.snapshotPayload());

            sequence = append(writer, original, sequence,
                    OrderStateMachine.EVENT_CANCEL_ORDER,
                    OrderStateMachine.encodeCancelOrder(3L));
            sequence = append(writer, original, sequence,
                    OrderStateMachine.EVENT_NEW_ORDER,
                    OrderStateMachine.encodeNewOrder(4L, 40L, 100L, 4L, Side.SELL.code()));
            append(writer, original, sequence,
                    OrderStateMachine.EVENT_MODIFY_ORDER,
                    OrderStateMachine.encodeModifyOrder(2L, 99L, 10L));
            writer.commit();
        }

        TradeRecorder recoveredTrades = new TradeRecorder();
        OrderStateMachine recovered = new OrderStateMachine(1, 1024, 1024, recoveredTrades);
        WalRecovery.RecoveryResult result =
                WalRecovery.recover(snapshots, walDir, 1, recovered);
        MatchingEngine engine = recovered.engine();

        assertThat(result.replayedRecords()).isEqualTo(3);
        assertThat(result.lastSequence()).isEqualTo(6L);
        assertThat(recovered.lastSequence()).isEqualTo(6L);
        assertThat(engine.activeOrderCount()).isEqualTo(1);
        assertThat(engine.bestBidPrice()).isEqualTo(-1L);
        assertThat(engine.bestAskPrice()).isEqualTo(99L);
        assertThat(engine.bestAskQuantity()).isEqualTo(4L);
        assertThat(engine.tradeCount()).isEqualTo(2L);
        assertThat(recoveredTrades.size()).isEqualTo(2);
        assertThat(Arrays.equals(original.snapshotPayload(), recovered.snapshotPayload())).isTrue();

        // restored index must still reject duplicate order ids
        assertThat(engine.submitLimit(2L, 20L, 99L, 10L, Side.SELL.code()))
                .isEqualTo(MatchingEngine.SUBMIT_REJECTED_DUPLICATE);
    }

    private static long append(
            WalWriter writer, OrderStateMachine state, long sequence, int eventType, byte[] payload) {
        writer.append(sequence, eventType, payload);
        state.apply(new WalRecord(sequence, eventType, payload));
        return sequence + 1L;
    }
}