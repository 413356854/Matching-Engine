package com.exchange.shadow.replica;

import static org.assertj.core.api.Assertions.assertThat;

import com.exchange.common.market.Side;
import com.exchange.order.wal.OrderStateMachine;
import com.exchange.shadow.ShadowTestSupport;
import com.exchange.shadow.replay.ShadowReplayWorker;
import com.exchange.wal.SnapshotStore;
import com.exchange.wal.WalConfig;
import com.exchange.wal.WalWriter;
import java.nio.file.Path;
import java.util.Arrays;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class ShadowRestartTest {

    @TempDir
    Path tempDir;

    @Test
    void restartFromOwnSnapshotThenCatchUp() throws Exception {
        OrderStateMachine primary = new OrderStateMachine(1, 1024, 1024, ShadowTestSupport.NULL_SINK);
        Path walDir = tempDir.resolve("order-wal");
        SnapshotStore shadowSnapshots = new SnapshotStore(tempDir.resolve("shadow-snapshot"), 1);
        WalConfig config = new WalConfig(8192, 64, 0L, 4096);

        OrderStateMachine shadow = new OrderStateMachine(1, 1024, 1024, ShadowTestSupport.NULL_SINK);
        ShadowReplayWorker worker = new ShadowReplayWorker(shadow, walDir, 1, shadowSnapshots);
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
        worker.restore();
        worker.writeSnapshot();
        assertThat(shadowSnapshots.load().sequence()).isEqualTo(3L);

        // advance the primary while the shadow is "down"
        try (WalWriter writer = new WalWriter(walDir, 1, config)) {
            long sequence = primary.lastSequence() + 1L;
            sequence = ShadowTestSupport.append(writer, primary, sequence,
                    OrderStateMachine.EVENT_CANCEL_ORDER,
                    OrderStateMachine.encodeCancelOrder(3L));
            ShadowTestSupport.append(writer, primary, sequence,
                    OrderStateMachine.EVENT_MODIFY_ORDER,
                    OrderStateMachine.encodeModifyOrder(2L, 100L, 10L));
            writer.commit();
        }

        OrderStateMachine restarted = new OrderStateMachine(1, 1024, 1024, ShadowTestSupport.NULL_SINK);
        ShadowReplayWorker restartedWorker =
                new ShadowReplayWorker(restarted, walDir, 1, shadowSnapshots);
        ShadowReplayWorker.Progress progress = restartedWorker.restore();
        assertThat(progress.appliedSequence()).isEqualTo(primary.lastSequence());
        assertThat(progress.appliedRecords()).isEqualTo(primary.lastSequence());
        assertThat(Arrays.equals(primary.snapshotPayload(), restarted.snapshotPayload())).isTrue();
        assertThat(restartedWorker.appliedSequence()).isEqualTo(5L);
    }
}