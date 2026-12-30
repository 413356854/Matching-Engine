package com.exchange.account.wal;

import static org.assertj.core.api.Assertions.assertThat;

import com.exchange.account.partition.AccountEngine;
import com.exchange.wal.SnapshotStore;
import com.exchange.wal.WalConfig;
import com.exchange.wal.WalRecovery;
import com.exchange.wal.WalRecord;
import com.exchange.wal.WalWriter;
import java.nio.ByteBuffer;
import java.nio.file.Path;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class AccountWalRecoveryTest {

    @TempDir
    Path tempDir;

    @Test
    void snapshotPlusWalletReplayRestoresBalancesOnly() throws Exception {
        AccountEngine original = new AccountEngine(2, 2);
        original.deposit(101L, 1, 1_000_000L);
        original.deposit(202L, 0, 100L);
        AccountStateMachine originalState = new AccountStateMachine(original);

        Path walDir = tempDir.resolve("account-wal");
        SnapshotStore snapshots = new SnapshotStore(tempDir.resolve("account-snapshot"), 0);
        WalConfig config = new WalConfig(4096, 64, 0L, 4096);
        try (WalWriter writer = new WalWriter(walDir, 0, config)) {
            long sequence = 1L;
            byte[] freezeBuy = AccountStateMachine.encodeFreeze(101L, 1L, 1, 1_000L);
            writer.append(sequence, AccountStateMachine.EVENT_FREEZE, freezeBuy);
            originalState.apply(new WalRecord(sequence++, AccountStateMachine.EVENT_FREEZE, freezeBuy));

            byte[] freezeSell = AccountStateMachine.encodeFreeze(202L, 2L, 0, 10L);
            writer.append(sequence, AccountStateMachine.EVENT_FREEZE, freezeSell);
            originalState.apply(new WalRecord(sequence++, AccountStateMachine.EVENT_FREEZE, freezeSell));

            snapshots.write(
                    originalState.lastSequence(), 2L, originalState.snapshotPayload());

            byte[] settleBuyer = AccountStateMachine.encodeSettle(
                    101L, 900L, 1L, 1, 1_000L, 0, 10L);
            writer.append(sequence, AccountStateMachine.EVENT_SETTLE, settleBuyer);
            originalState.apply(new WalRecord(sequence++, AccountStateMachine.EVENT_SETTLE, settleBuyer));

            byte[] settleSeller = AccountStateMachine.encodeSettle(
                    202L, 900L, 2L, 0, 10L, 1, 1_000L);
            writer.append(sequence, AccountStateMachine.EVENT_SETTLE, settleSeller);
            originalState.apply(new WalRecord(sequence++, AccountStateMachine.EVENT_SETTLE, settleSeller));

            byte[] freezeAgain = AccountStateMachine.encodeFreeze(101L, 3L, 1, 500L);
            writer.append(sequence, AccountStateMachine.EVENT_FREEZE, freezeAgain);
            originalState.apply(new WalRecord(sequence, AccountStateMachine.EVENT_FREEZE, freezeAgain));
            writer.commit();
        }

        AccountEngine recovered = new AccountEngine(2, 2);
        AccountStateMachine recoveredState = new AccountStateMachine(recovered);
        WalRecovery.RecoveryResult result =
                WalRecovery.recover(snapshots, walDir, 0, recoveredState);

        assertThat(result.replayedRecords()).isEqualTo(3);
        assertThat(result.lastSequence()).isEqualTo(5L);
        assertThat(recoveredState.lastSequence()).isEqualTo(5L);
        assertThat(recovered.total(0)).isEqualTo(original.total(0));
        assertThat(recovered.total(1)).isEqualTo(original.total(1));
        assertThat(recovered.account(101L).available(1)).isEqualTo(998_500L);
        assertThat(recovered.account(101L).frozen(1)).isEqualTo(500L);
        assertThat(recovered.account(101L).available(0)).isEqualTo(10L);
        assertThat(recovered.account(202L).available(0)).isEqualTo(90L);
        assertThat(recovered.account(202L).available(1)).isEqualTo(1_000L);
        assertThat(recovered.totalFrozen(0)).isZero();
        // 快照恢复持久化流水序号，WAL 重放从该水位继续推进。
        assertThat(original.eventSequence()).isEqualTo(9L);
        assertThat(recovered.eventSequence()).isEqualTo(original.eventSequence());
        recovered.assertInvariants();
    }

    @Test
    void legacyV2EngineSnapshotRestoresBalancesAndStartsEventSequenceAtZero() {
        AccountEngine original = new AccountEngine(2, 2);
        original.deposit(101L, 1, 1_000L);
        original.freeze(101L, 1L, 1, 400L);
        assertThat(original.eventSequence()).isEqualTo(2L);

        byte[] v3 = original.snapshotPayload();
        // 去掉 v3 新增的 8 字节 eventSequence 并把版本号改回 2，模拟旧快照。
        ByteBuffer source = ByteBuffer.wrap(v3);
        byte[] v2 = new byte[v3.length - Long.BYTES];
        ByteBuffer target = ByteBuffer.wrap(v2);
        target.putInt(2);
        source.position(Integer.BYTES + Long.BYTES);
        target.put(source);

        AccountEngine restored = new AccountEngine(2, 2);
        restored.restoreSnapshot(v2);
        assertThat(restored.eventSequence()).isZero();
        assertThat(restored.account(101L).available(1)).isEqualTo(600L);
        assertThat(restored.account(101L).frozen(1)).isEqualTo(400L);
    }
}
