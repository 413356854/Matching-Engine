package com.exchange.account.backup;

import static org.assertj.core.api.Assertions.assertThat;

import com.exchange.account.partition.AccountEngine;
import com.exchange.account.partition.AccountPartitions;
import com.exchange.account.partition.AccountSlot;
import com.exchange.common.backup.BackupModule;
import com.exchange.common.backup.BackupRecord;
import com.exchange.common.backup.InMemoryBackupAdminPort;
import com.exchange.common.rpc.AccountCommandCodec;
import com.exchange.wal.MessageWalKind;
import com.exchange.wal.MessageWalWriter;
import com.exchange.wal.WalBatchRecord;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

/**
 * Account 备份模式：从 WAL 回放命令重建余额，通过 admin 备份表保存/恢复，
 * 只加载非最新完整 WAL 文件，不产生回执/资金流水输出。
 */
class AccountBackupReplayerTest {

    private static final int SLOT_COUNT = 2;
    private static final int ACCOUNT_COUNT = 3; // 0=BTC, 1=USDT, 2=ETH

    @TempDir
    Path tempDir;

    @Test
    void replaysAccountWalSavesBackupAndRestoresBalancesWithoutOutputs() throws Exception {
        Path walRoot = tempDir.resolve("wal");
        Path backupDir = tempDir.resolve("backup");
        // userId 101 -> slot 1，userId 202 -> slot 0
        writeSlot1(walRoot);
        rollToEmptyLatestFile(walRoot, 1, 2);
        writeSlot0(walRoot);
        rollToEmptyLatestFile(walRoot, 0, 1);
        InMemoryBackupAdminPort admin = new InMemoryBackupAdminPort();
        AccountPartitions partitions = new AccountPartitions(SLOT_COUNT, ACCOUNT_COUNT);
        AccountBackupReplayer replayer =
                new AccountBackupReplayer(walRoot, partitions, admin, backupDir, 5_000_000L);
        try {
            assertThat(replayer.replayAvailable()).isEqualTo(8L);

            assertThat(replayer.handledCount(1)).isEqualTo(6L);
            assertThat(replayer.appliedRecords(1)).isEqualTo(6L);
            // 整文件执行后写一份余额记录明文 JSON 备份并保存一条备份路径记录
            assertThat(replayer.savedRecords(1)).isEqualTo(1L);
            assertThat(replayer.freezeCount(1)).isEqualTo(2L);
            assertThat(replayer.releaseCount(1)).isEqualTo(1L);
            assertThat(replayer.settleCount(1)).isEqualTo(1L);
            assertThat(replayer.depositCount(1)).isEqualTo(2L);
            assertThat(replayer.lastSequence(1)).isEqualTo(2L);
            assertThat(replayer.decodeErrors(1)).isZero();
            assertThat(replayer.isFailed(1)).isFalse();

            assertThat(replayer.handledCount(0)).isEqualTo(2L);
            assertThat(replayer.appliedRecords(0)).isEqualTo(2L);
            assertThat(replayer.savedRecords(0)).isEqualTo(1L);
            assertThat(replayer.freezeCount(0)).isEqualTo(1L);
            assertThat(replayer.depositCount(0)).isEqualTo(1L);
            assertThat(replayer.lastSequence(0)).isEqualTo(1L);

            assertBalances(partitions);
            partitions.assertInvariants();

            List<BackupRecord> slot1Records =
                    admin.listRecords(BackupModule.ACCOUNT, 1, 0L, null, 100);
            assertThat(slot1Records).hasSize(1);
            assertThat(slot1Records).extracting(BackupRecord::walSequence)
                    .containsExactly(2L);
            BackupRecord latest = admin.findLatest(BackupModule.ACCOUNT, 1).orElseThrow();
            assertThat(latest.walFileIndex()).isZero();
            Path backupFile = Path.of(latest.backupPath());
            assertThat(Files.exists(backupFile)).isTrue();
            String json = Files.readString(backupFile, StandardCharsets.UTF_8);
            // 明文 JSON 直接记录余额记录集，不做 encode
            JsonNode document = new JsonMapper().readTree(json);
            assertThat(document.get("module").asText()).isEqualTo("ACCOUNT");
            assertThat(document.get("slot").asInt()).isEqualTo(1);
            assertThat(document.get("walSequence").asLong()).isEqualTo(2L);
            // 持久化资金流水序号：成功流水 3（seq1）+ 2（seq2 settleFill 两腿）= 5；
            // 失败冻结与非法充值不推进序号。
            assertThat(document.get("eventSequence").asLong()).isEqualTo(5L);
            assertThat(partitions.engine(1).eventSequence()).isEqualTo(5L);
            assertThat(partitions.engine(0).eventSequence()).isEqualTo(2L);
            assertThat(document.get("accounts").size()).isEqualTo(1);
            assertThat(document.get("accounts").get(0).get("userId").asLong()).isEqualTo(101L);
            assertThat(document.get("accounts").get(0).get("balances").size())
                    .isEqualTo(ACCOUNT_COUNT);
        } finally {
            replayer.close();
        }

        // 新实例：读取最新备份记录的 JSON 文件恢复余额记录，从备份位点继续
        AccountPartitions restoredPartitions =
                new AccountPartitions(SLOT_COUNT, ACCOUNT_COUNT);
        AccountBackupReplayer restarted =
                new AccountBackupReplayer(
                        walRoot, restoredPartitions, admin, backupDir, 5_000_000L);
        try {
            restarted.restoreFromBackup();
            // 恢复的内存记录条数：每个用户 ACCOUNT_COUNT 条余额记录
            assertThat(restarted.restoredRecords(1)).isEqualTo(ACCOUNT_COUNT);
            assertThat(restarted.restoredRecords(0)).isEqualTo(ACCOUNT_COUNT);
            assertBalances(restoredPartitions);
            // 备份 JSON 恢复持久化流水序号，重启后从该水位继续编号。
            assertThat(restoredPartitions.engine(1).eventSequence()).isEqualTo(5L);
            assertThat(restoredPartitions.engine(0).eventSequence()).isEqualTo(2L);

            assertThat(restarted.replayAvailable()).isZero();
            assertThat(restarted.appliedRecords(1)).isZero();
            assertThat(restarted.duplicateRecords(1)).isZero();
            assertThat(restarted.duplicateRecords(0)).isZero();
            assertThat(restarted.savedRecords(1)).isZero();
            assertBalances(restoredPartitions);

            restoredPartitions.engine(1).deposit(101L, 1, 1L);
            assertThat(restoredPartitions.engine(1).eventSequence()).isEqualTo(6L);
        } finally {
            restarted.close();
        }
    }

    @Test
    void legacyBackupJsonWithoutEventSequenceRestoresBalancesAndKeepsCurrentSequence() throws Exception {
        Path walRoot = tempDir.resolve("wal-legacy");
        writeSlot0(walRoot);
        rollToEmptyLatestFile(walRoot, 0, 1);
        InMemoryBackupAdminPort admin = new InMemoryBackupAdminPort();
        Path backupDir = tempDir.resolve("backup-legacy");
        AccountPartitions partitions = new AccountPartitions(SLOT_COUNT, ACCOUNT_COUNT);
        AccountBackupReplayer replayer =
                new AccountBackupReplayer(walRoot, partitions, admin, backupDir, 5_000_000L);
        try {
            assertThat(replayer.replayAvailable()).isPositive();
        } finally {
            replayer.close();
        }
        BackupRecord latest = admin.findLatest(BackupModule.ACCOUNT, 0).orElseThrow();
        String json = Files.readString(Path.of(latest.backupPath()), StandardCharsets.UTF_8);
        JsonMapper mapper = new JsonMapper();
        tools.jackson.databind.node.ObjectNode legacy =
                (tools.jackson.databind.node.ObjectNode) mapper.readTree(json);
        assertThat(legacy.remove("eventSequence")).isNotNull();
        String legacyJson = mapper.writeValueAsString(legacy);

        AccountEngine engine = new AccountEngine(ACCOUNT_COUNT, 1, 0, null);
        assertThat(new AccountBackupCodec(engine).decodeAndRestore(legacyJson, latest))
                .isEqualTo(ACCOUNT_COUNT);
        assertThat(engine.eventSequence()).isZero();
        assertThat(engine.account(202L).available(0)).isEqualTo(30L);
        assertThat(engine.account(202L).frozen(0)).isEqualTo(20L);
    }

    @Test
    void waitsForLatestFileToBecomeNonLatestThenFollowsNewFiles() throws Exception {
        Path walRoot = tempDir.resolve("wal-follow");
        InMemoryBackupAdminPort admin = new InMemoryBackupAdminPort();
        AccountPartitions partitions = new AccountPartitions(SLOT_COUNT, ACCOUNT_COUNT);
        MessageWalWriter writer =
                new MessageWalWriter(walRoot, MessageWalKind.ACCOUNT, 1, 1);
        AccountBackupReplayer replayer =
                new AccountBackupReplayer(walRoot, partitions, admin,
                        tempDir.resolve("backup"), 5_000_000L);
        try {
            writer.append(1L, AccountCommandCodec.encodeDeposit(1L, 101L, 1, 1_000L));
            writer.commit();
            // 文件1仍是最新文件：不加载
            assertThat(replayer.replayAvailable()).isZero();
            assertThat(partitions.findAccount(101L)).isNull();

            replayer.startFollowing();
            // seq2 触发滚动出文件2，文件1成为非最新文件后被加载（只加载到 seq1）
            writer.append(2L, AccountCommandCodec.encodeDeposit(2L, 101L, 1, 500L));
            writer.commit();
            awaitHandled(replayer, 1, 1L);
            assertThat(partitions.findAccount(101L).available(1)).isEqualTo(1_000L);
            assertThat(replayer.lastSequence(1)).isEqualTo(1L);

            // seq3 触发滚动出文件3，文件2成为非最新文件后加载 seq2
            writer.append(3L, AccountCommandCodec.encodeDeposit(3L, 101L, 1, 100L));
            writer.commit();
            awaitHandled(replayer, 1, 2L);
            assertThat(partitions.findAccount(101L).available(1)).isEqualTo(1_500L);
            assertThat(replayer.lastSequence(1)).isEqualTo(2L);

            // seq4 触发滚动出文件4，文件3成为非最新文件后加载 seq3；seq4 仍在最新文件不加载
            writer.append(4L, AccountCommandCodec.encodeDeposit(4L, 101L, 1, 50L));
            writer.commit();
            awaitHandled(replayer, 1, 3L);
            assertThat(partitions.findAccount(101L).available(1)).isEqualTo(1_600L);
            assertThat(replayer.lastSequence(1)).isEqualTo(3L);
            assertThat(admin.listRecords(BackupModule.ACCOUNT, 1, 0L, null, 10))
                    .extracting(BackupRecord::walSequence)
                    .containsExactly(1L, 2L, 3L);
        } finally {
            replayer.close();
            writer.close();
        }
    }

    private static void assertBalances(AccountPartitions partitions) {
        AccountSlot user101 = partitions.findAccount(101L);
        assertThat(user101).isNotNull();
        assertThat(user101.available(1)).isEqualTo(700L);
        assertThat(user101.frozen(1)).isZero();
        assertThat(user101.available(0)).isEqualTo(3L);

        AccountSlot user202 = partitions.findAccount(202L);
        assertThat(user202).isNotNull();
        assertThat(user202.available(0)).isEqualTo(30L);
        assertThat(user202.frozen(0)).isEqualTo(20L);
        assertThat(user202.available(1)).isZero();
    }

    private static void writeSlot1(Path walRoot) throws Exception {
        try (MessageWalWriter writer =
                new MessageWalWriter(walRoot, MessageWalKind.ACCOUNT, 1, 2)) {
            // 按流水批次写入：一个批次帧内包含多条 Account 命令记录的载荷列表
            writer.appendBatch(1L, WalBatchRecord.TypeSource.ACCOUNT, List.of(
                    AccountCommandCodec.encodeDeposit(1L, 101L, 1, 1_000L),
                    AccountCommandCodec.encodeFreeze(101L, 1L, 1L, 1, 1, 400L),
                    AccountCommandCodec.encodeRelease(101L, 1L, 1, 100L)));
            writer.appendBatch(2L, WalBatchRecord.TypeSource.ACCOUNT, List.of(
                    AccountCommandCodec.encodeSettleFill(
                            101L, 9L, 2L, 1, 300L, 0, 3L),
                    // 可用余额 700，冻结 800 失败，不应改变余额
                    AccountCommandCodec.encodeFreeze(101L, 3L, 3L, 1, 1, 800L),
                    // 非法币种账户充值：忽略
                    AccountCommandCodec.encodeDeposit(2L, 101L, 99, 50L)));
            writer.commit();
        }
    }

    private static void writeSlot0(Path walRoot) throws Exception {
        try (MessageWalWriter writer =
                new MessageWalWriter(walRoot, MessageWalKind.ACCOUNT, 0, 1)) {
            writer.appendBatch(1L, WalBatchRecord.TypeSource.ACCOUNT, List.of(
                    AccountCommandCodec.encodeDeposit(3L, 202L, 0, 50L),
                    AccountCommandCodec.encodeFreeze(202L, 5L, 5L, 1, 0, 20L)));
            writer.commit();
        }
    }

    /** 重新打开 writer：已满文件会自动滚动创建下一个最新空文件。 */
    private static void rollToEmptyLatestFile(
            Path walRoot, int slot, int messagesPerFile) throws Exception {
        try (MessageWalWriter ignored =
                new MessageWalWriter(walRoot, MessageWalKind.ACCOUNT, slot, messagesPerFile)) {
            // 打开即滚动创建最新空文件
        }
    }

    private static void awaitHandled(
            AccountBackupReplayer replayer, int slot, long expected) throws Exception {
        long deadline = System.nanoTime() + 5_000_000_000L;
        while (replayer.handledCount(slot) < expected) {
            if (System.nanoTime() >= deadline) {
                throw new AssertionError(
                        "timeout waiting for backup replay handled=" + replayer.handledCount(slot));
            }
            Thread.sleep(5L);
        }
    }
}
