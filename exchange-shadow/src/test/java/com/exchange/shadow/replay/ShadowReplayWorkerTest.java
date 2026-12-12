package com.exchange.shadow.replay;

import static org.assertj.core.api.Assertions.assertThat;

import com.exchange.common.market.Side;
import com.exchange.order.wal.OrderStateMachine;
import com.exchange.shadow.ShadowTestSupport;
import com.exchange.shadow.reconcile.StateHasher;
import com.exchange.wal.SnapshotStore;
import com.exchange.wal.WalConfig;
import com.exchange.wal.WalWriter;
import java.nio.file.Path;
import java.util.Arrays;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class ShadowReplayWorkerTest {

    @TempDir
    Path tempDir;

    @Test
    void replaysOrderWalIntoIndependentState() throws Exception {
        OrderStateMachine primary = new OrderStateMachine(1, 1024, 1024, ShadowTestSupport.NULL_SINK);
        Path walDir = tempDir.resolve("order-wal");
        WalConfig config = new WalConfig(8192, 64, 0L, 4096);
        try (WalWriter writer = new WalWriter(walDir, 1, config)) {
            long sequence = 1L;
            sequence = ShadowTestSupport.append(writer, primary, sequence,
                    OrderStateMachine.EVENT_NEW_ORDER,
                    OrderStateMachine.encodeNewOrder(1L, 10L, 100L, 10L, Side.BUY.code()));
            sequence = ShadowTestSupport.append(writer, primary, sequence,
                    OrderStateMachine.EVENT_NEW_ORDER,
                    OrderStateMachine.encodeNewOrder(2L, 20L, 101L, 10L, Side.SELL.code()));
            ShadowTestSupport.append(writer, primary, sequence,
                    OrderStateMachine.EVENT_NEW_ORDER,
                    OrderStateMachine.encodeNewOrder(3L, 30L, 99L, 5L, Side.BUY.code()));
            writer.commit();
        }

        OrderStateMachine shadow = new OrderStateMachine(1, 1024, 1024, ShadowTestSupport.NULL_SINK);
        ShadowReplayWorker worker = new ShadowReplayWorker(
                shadow, walDir, 1, new SnapshotStore(tempDir.resolve("shadow-snapshot"), 1));
        ShadowReplayWorker.Progress progress = worker.restore();

        assertThat(progress.appliedSequence()).isEqualTo(3L);
        assertThat(progress.appliedRecords()).isEqualTo(3L);
        assertThat(progress.replayedRecords()).isEqualTo(3);
        assertThat(Arrays.equals(primary.snapshotPayload(), shadow.snapshotPayload())).isTrue();

        // replaying the same WAL again must produce the same state hash
        OrderStateMachine shadow2 = new OrderStateMachine(1, 1024, 1024, ShadowTestSupport.NULL_SINK);
        ShadowReplayWorker worker2 = new ShadowReplayWorker(
                shadow2, walDir, 1, new SnapshotStore(tempDir.resolve("shadow-snapshot-2"), 1));
        worker2.restore();
        assertThat(StateHasher.hex(StateHasher.sha256(shadow.snapshotPayload())))
                .isEqualTo(StateHasher.hex(StateHasher.sha256(shadow2.snapshotPayload())));
    }
}