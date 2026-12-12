package com.exchange.shadow.replica;

import static org.assertj.core.api.Assertions.assertThat;

import com.exchange.account.partition.AccountEngine;
import com.exchange.account.settlement.SymbolAssets;
import com.exchange.account.wal.AccountStateMachine;
import com.exchange.common.market.Side;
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
        SymbolAssets symbols = new SymbolAssets(2, 2);
        symbols.register(1, 0, 1);
        AccountEngine primary = new AccountEngine(8, 2, 2, symbols, 256, 4096);
        primary.deposit(101L, 1, 1_000_000L);
        primary.deposit(202L, 0, 100L);
        AccountStateMachine primaryState = new AccountStateMachine(primary);
        byte[] baselineSnapshot = primaryState.snapshotPayload(); // deposits, sequence 0

        Path walDir = tempDir.resolve("account-wal");
        WalConfig config = new WalConfig(4096, 64, 0L, 4096);
        try (WalWriter writer = new WalWriter(walDir, 0, config)) {
            long sequence = 1L;
            byte[] freezeBuy = AccountStateMachine.encodeFreeze(101L, 1L, 11L, 1, 1_000L);
            writer.append(sequence, AccountStateMachine.EVENT_FREEZE, freezeBuy);
            primaryState.apply(new WalRecord(sequence++, AccountStateMachine.EVENT_FREEZE, freezeBuy));

            byte[] freezeSell = AccountStateMachine.encodeFreeze(202L, 2L, 22L, 0, 10L);
            writer.append(sequence, AccountStateMachine.EVENT_FREEZE, freezeSell);
            primaryState.apply(new WalRecord(sequence++, AccountStateMachine.EVENT_FREEZE, freezeSell));

            byte[] settle = AccountStateMachine.encodeSettleTrade(
                    900L, 1, 1L, 2L, 101L, 202L, 100L, 10L, Side.BUY.code());
            writer.append(sequence, AccountStateMachine.EVENT_SETTLE_TRADE, settle);
            primaryState.apply(new WalRecord(sequence, AccountStateMachine.EVENT_SETTLE_TRADE, settle));
            writer.commit();
        }

        AccountEngine shadow = new AccountEngine(8, 2, 2, symbols, 256, 4096);
        AccountStateMachine shadowState = new AccountStateMachine(shadow);
        shadowState.restore(baselineSnapshot);
        ShadowReplayWorker worker = new ShadowReplayWorker(
                shadowState, walDir, 0, new SnapshotStore(tempDir.resolve("shadow-snapshot"), 0));
        ShadowReplayWorker.Progress progress = worker.restore();

        assertThat(progress.replayedRecords()).isEqualTo(3);
        assertThat(progress.appliedSequence()).isEqualTo(3L);
        assertThat(Arrays.equals(primaryState.snapshotPayload(), shadowState.snapshotPayload())).isTrue();
    }
}