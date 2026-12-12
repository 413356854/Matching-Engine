package com.exchange.account.wal;

import static org.assertj.core.api.Assertions.assertThat;

import com.exchange.account.AccountResult;
import com.exchange.account.partition.AccountEngine;
import com.exchange.account.settlement.SymbolAssets;
import com.exchange.common.market.Side;
import com.exchange.wal.SnapshotStore;
import com.exchange.wal.WalConfig;
import com.exchange.wal.WalRecovery;
import com.exchange.wal.WalRecord;
import com.exchange.wal.WalWriter;
import java.nio.file.Path;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class AccountWalRecoveryTest {

    @TempDir
    Path tempDir;

    @Test
    void snapshotPlusWalletReplayRestoresBalancesAndIdempotency() throws Exception {
        SymbolAssets symbols = new SymbolAssets(2, 2);
        symbols.register(1, 0, 1);
        AccountEngine original = new AccountEngine(8, 2, 2, symbols, 256, 4096);
        original.deposit(101L, 1, 1_000_000L);
        original.deposit(202L, 0, 100L);
        AccountStateMachine originalState = new AccountStateMachine(original);

        Path walDir = tempDir.resolve("account-wal");
        SnapshotStore snapshots = new SnapshotStore(tempDir.resolve("account-snapshot"), 0);
        WalConfig config = new WalConfig(4096, 64, 0L, 4096);
        try (WalWriter writer = new WalWriter(walDir, 0, config)) {
            long sequence = 1L;
            byte[] freezeBuy = AccountStateMachine.encodeFreeze(101L, 1L, 11L, 1, 1_000L);
            writer.append(sequence, AccountStateMachine.EVENT_FREEZE, freezeBuy);
            originalState.apply(new WalRecord(sequence++, AccountStateMachine.EVENT_FREEZE, freezeBuy));

            byte[] freezeSell = AccountStateMachine.encodeFreeze(202L, 2L, 22L, 0, 10L);
            writer.append(sequence, AccountStateMachine.EVENT_FREEZE, freezeSell);
            originalState.apply(new WalRecord(sequence++, AccountStateMachine.EVENT_FREEZE, freezeSell));

            snapshots.write(
                    originalState.lastSequence(), 2L, originalState.snapshotPayload());

            byte[] settle = AccountStateMachine.encodeSettleTrade(
                    900L, 1, 1L, 2L, 101L, 202L, 100L, 10L, Side.BUY.code());
            writer.append(sequence, AccountStateMachine.EVENT_SETTLE_TRADE, settle);
            originalState.apply(new WalRecord(sequence++, AccountStateMachine.EVENT_SETTLE_TRADE, settle));

            byte[] freezeAgain = AccountStateMachine.encodeFreeze(101L, 3L, 33L, 1, 500L);
            writer.append(sequence, AccountStateMachine.EVENT_FREEZE, freezeAgain);
            originalState.apply(new WalRecord(sequence, AccountStateMachine.EVENT_FREEZE, freezeAgain));
            writer.commit();
        }

        AccountEngine recovered = new AccountEngine(8, 2, 2, symbols, 256, 4096);
        AccountStateMachine recoveredState = new AccountStateMachine(recovered);
        WalRecovery.RecoveryResult result =
                WalRecovery.recover(snapshots, walDir, 0, recoveredState);

        assertThat(result.replayedRecords()).isEqualTo(2);
        assertThat(result.lastSequence()).isEqualTo(4L);
        assertThat(recoveredState.lastSequence()).isEqualTo(4L);
        assertThat(recovered.total(0)).isEqualTo(original.total(0));
        assertThat(recovered.total(1)).isEqualTo(original.total(1));
        assertThat(recovered.account(101L).available(1)).isEqualTo(998_500L);
        assertThat(recovered.account(101L).frozen(1)).isEqualTo(500L);
        assertThat(recovered.account(101L).available(0)).isEqualTo(10L);
        assertThat(recovered.account(202L).available(0)).isEqualTo(90L);
        assertThat(recovered.account(202L).available(1)).isEqualTo(1_000L);
        assertThat(recovered.totalFrozen(0)).isZero();
        recovered.assertInvariants();

        // idempotency state must be restored: duplicate freeze and duplicate settlement are no-ops.
        assertThat(recovered.freeze(101L, 1L, 11L, 1, 1_000L)).isEqualTo(AccountResult.DUPLICATE);
        assertThat(recovered.settleTrade(
                900L, 1, 1L, 2L, 101L, 202L, 100L, 10L, Side.BUY.code())).isEqualTo(AccountResult.OK);
        assertThat(recovered.account(101L).available(1)).isEqualTo(998_500L);
        assertThat(recovered.account(101L).frozen(1)).isEqualTo(500L);
    }
}