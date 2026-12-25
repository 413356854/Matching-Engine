package com.exchange.shadow.replica;

import static org.assertj.core.api.Assertions.assertThat;

import com.exchange.account.partition.AccountEngine;
import com.exchange.account.wal.AccountStateMachine;
import com.exchange.shadow.replay.ShadowReplayWorker;
import com.exchange.wal.SnapshotStore;
import com.exchange.wal.WalConfig;
import com.exchange.wal.WalRecord;
import com.exchange.wal.WalWriter;
import java.nio.file.Path;
import java.util.Arrays;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class ShadowAccountReplayTest {

    @TempDir
    Path tempDir;

    @Test
    void replaysAccountWalIntoIndependentAccountEngine() throws Exception {
        AccountEngine primary = new AccountEngine(2, 2);
        primary.deposit(101L, 1, 1_000_000L);
        primary.deposit(202L, 0, 100L);
        AccountStateMachine primaryState = new AccountStateMachine(primary);
        byte[] baselineSnapshot = primaryState.snapshotPayload(); // deposits, sequence 0

        Path walDir = tempDir.resolve("account-wal");
        WalConfig config = new WalConfig(4096, 64, 0L, 4096);
        try (WalWriter writer = new WalWriter(walDir, 0, config)) {
            long sequence = 1L;
            byte[] freezeBuy = AccountStateMachine.encodeFreeze(101L, 1L, 1, 1_000L);
            writer.append(sequence, AccountStateMachine.EVENT_FREEZE, freezeBuy);
            primaryState.apply(new WalRecord(sequence++, AccountStateMachine.EVENT_FREEZE, freezeBuy));

            byte[] freezeSell = AccountStateMachine.encodeFreeze(202L, 2L, 0, 10L);
            writer.append(sequence, AccountStateMachine.EVENT_FREEZE, freezeSell);
            primaryState.apply(new WalRecord(sequence++, AccountStateMachine.EVENT_FREEZE, freezeSell));

            byte[] settleBuyer = AccountStateMachine.encodeSettle(
                    101L, 900L, 1L, 1, 1_000L, 0, 10L);
            writer.append(sequence, AccountStateMachine.EVENT_SETTLE, settleBuyer);
            primaryState.apply(new WalRecord(sequence++, AccountStateMachine.EVENT_SETTLE, settleBuyer));

            byte[] settleSeller = AccountStateMachine.encodeSettle(
                    202L, 900L, 2L, 0, 10L, 1, 1_000L);
            writer.append(sequence, AccountStateMachine.EVENT_SETTLE, settleSeller);
            primaryState.apply(new WalRecord(sequence, AccountStateMachine.EVENT_SETTLE, settleSeller));
            writer.commit();
        }

        AccountEngine shadow = new AccountEngine(2, 2);
        AccountStateMachine shadowState = new AccountStateMachine(shadow);
        shadowState.restore(baselineSnapshot);
        ShadowReplayWorker worker = new ShadowReplayWorker(
                shadowState, walDir, 0, new SnapshotStore(tempDir.resolve("shadow-snapshot"), 0));
        ShadowReplayWorker.Progress progress = worker.restore();

        assertThat(progress.replayedRecords()).isEqualTo(4);
        assertThat(progress.appliedSequence()).isEqualTo(4L);
        assertThat(Arrays.equals(primaryState.snapshotPayload(), shadowState.snapshotPayload())).isTrue();
    }
}
