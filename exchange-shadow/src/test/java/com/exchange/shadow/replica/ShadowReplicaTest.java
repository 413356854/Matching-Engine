package com.exchange.shadow.replica;

import static org.assertj.core.api.Assertions.assertThat;

import com.exchange.common.market.Side;
import com.exchange.order.wal.OrderStateMachine;
import com.exchange.shadow.ShadowTestSupport;
import com.exchange.shadow.replay.ShadowReplayWorker;
import com.exchange.shadow.status.ShadowStatus;
import com.exchange.wal.SnapshotStore;
import com.exchange.wal.WalConfig;
import com.exchange.wal.WalWriter;
import java.nio.file.Path;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class ShadowReplicaTest {

    @TempDir
    Path tempDir;

    private OrderStateMachine primary;
    private OrderStateMachine shadow;
    private ShadowReplica replica;

    private void setUpThreeOrders(Path walDir) throws Exception {
        primary = new OrderStateMachine(1, 1024, 1024, ShadowTestSupport.NULL_SINK);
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
        shadow = new OrderStateMachine(1, 1024, 1024, ShadowTestSupport.NULL_SINK);
    }

    @Test
    void reachesReadyAndDetectsInjectedMismatch() throws Exception {
        Path walDir = tempDir.resolve("order-wal");
        setUpThreeOrders(walDir);
        AtomicLong sourceSequence = new AtomicLong();
        ShadowReplayWorker worker = new ShadowReplayWorker(
                shadow, walDir, 1, new SnapshotStore(tempDir.resolve("shadow-snapshot"), 1));
        replica = new ShadowReplica(worker, new ShadowReplica.PrimaryStateSource() {
            @Override
            public long committedSequence() {
                return sourceSequence.get() == 0L ? primary.lastSequence() : sourceSequence.get();
            }

            @Override
            public byte[] stateSnapshot() {
                return primary.snapshotPayload();
            }
        });

        ShadowMetrics ready = replica.start();
        assertThat(ready.status()).isEqualTo(ShadowStatus.READY);
        assertThat(ready.lag()).isZero();
        assertThat(ready.mismatchCount()).isZero();

        // inject a difference into the shadow state
        shadow.engine().cancel(2L);
        ShadowMetrics mismatch = replica.refresh();
        assertThat(mismatch.status()).isEqualTo(ShadowStatus.MISMATCH);
        assertThat(mismatch.mismatchCount()).isEqualTo(1L);
    }

    @Test
    void laggingShadowCatchesUpAndBecomesReady() throws Exception {
        Path walDir = tempDir.resolve("order-wal");
        setUpThreeOrders(walDir);
        AtomicLong sourceSequence = new AtomicLong();
        ShadowReplayWorker worker = new ShadowReplayWorker(
                shadow, walDir, 1, new SnapshotStore(tempDir.resolve("shadow-snapshot"), 1));
        replica = new ShadowReplica(worker, new ShadowReplica.PrimaryStateSource() {
            @Override
            public long committedSequence() {
                return sourceSequence.get() == 0L ? primary.lastSequence() : sourceSequence.get();
            }

            @Override
            public byte[] stateSnapshot() {
                return primary.snapshotPayload();
            }
        });

        replica.start();
        sourceSequence.set(primary.lastSequence() + 1L);
        ShadowMetrics lagging = replica.refresh();
        assertThat(lagging.status()).isEqualTo(ShadowStatus.LAGGING);
        assertThat(lagging.lag()).isEqualTo(1L);
        assertThat(lagging.rpo()).isEqualTo(1L);

        sourceSequence.set(0L);
        ShadowMetrics caughtUp = replica.refresh();
        assertThat(caughtUp.status()).isEqualTo(ShadowStatus.READY);
        assertThat(caughtUp.lag()).isZero();
    }
}