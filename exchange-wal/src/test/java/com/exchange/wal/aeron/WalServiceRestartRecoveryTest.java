package com.exchange.wal.aeron;

import static org.assertj.core.api.Assertions.assertThat;

import com.exchange.transport.SlotStreamTopology;
import com.exchange.transport.aeron.AeronSupport;
import com.exchange.common.api.OrderRequest;
import com.exchange.common.api.WalConsumedModel;
import com.exchange.common.backup.BackupModule;
import com.exchange.common.backup.BackupRecord;
import com.exchange.common.backup.InMemoryBackupAdminPort;
import com.exchange.common.market.Side;
import com.exchange.common.rpc.OrderIngressCodec;
import com.exchange.common.rpc.WalConsumedQueryCodec;
import com.exchange.wal.MessageWalFiles;
import com.exchange.wal.MessageWalKind;
import com.exchange.wal.MessageWalReader;
import com.exchange.wal.MessageWalWriter;
import com.exchange.wal.WalBatchRecord;
import com.exchange.wal.consumed.WalAccountAppliedSnapshot;
import com.exchange.wal.consumed.WalConsumedCommit;
import com.exchange.wal.consumed.WalConsumedCommitLog;
import com.exchange.wal.consumed.WalConsumedMsgType;
import com.exchange.wal.consumed.WalConsumedProgress;
import com.exchange.wal.consumed.WalConsumedStartup;
import com.exchange.wal.restart.AeronWalRestartControl;
import com.exchange.wal.restart.WalRestartReplayer;
import io.aeron.driver.MediaDriver;
import io.aeron.Aeron;
import io.aeron.Publication;
import io.aeron.Subscription;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.locks.LockSupport;
import java.util.function.Consumer;
import org.agrona.concurrent.UnsafeBuffer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * WAL 重启以全局 consumed.commit 为唯一提交边界：已提交前缀保留，超出边界的 WAL 尾部
 * （含最新文件中的多余批次）在 writer 打开前截掉，不再扫描 WAL 推断 consumed。
 */
class WalServiceRestartRecoveryTest {

    private static final String CHANNEL = "aeron:ipc";

    @TempDir
    Path tempDir;

    @Test
    void restartTruncatesUncommittedWalTailFromGlobalCommitAndKeepsStableAfterSecondRestart()
            throws Exception {
        Path aeronDir = tempDir.resolve("aeron");
        Files.createDirectories(aeronDir);
        MediaDriver driver = MediaDriver.launch(new MediaDriver.Context()
                .aeronDirectoryName(aeronDir.toAbsolutePath().toString())
                .dirDeleteOnStart(true)
                .dirDeleteOnShutdown(true)
                .warnIfDirectoryExists(false));
        Path walRoot = tempDir.resolve("wal-restart-tail");
        SlotStreamTopology topology = SlotStreamTopology.defaults();
        int slot = 0;
        try {
            writeSixBatches(walRoot);
            // 全局 commit：ORDER_INSERT=5、ORDER_UPDATE=4（前缀 seq=1..5）；
            // seq=6 已写入 WAL 但从未进入全局 commit，是未提交尾部。
            WalConsumedCommitLog.append(walRoot, new WalConsumedCommit(
                    1L,
                    List.of(
                            new WalConsumedProgress(
                                    slot, WalBatchRecord.TypeSource.ORDER_INSERT, 5L),
                            new WalConsumedProgress(
                                    slot, WalBatchRecord.TypeSource.ORDER_UPDATE, 4L)),
                    List.of(WalAccountAppliedSnapshot.EMPTY,
                            WalAccountAppliedSnapshot.EMPTY),
                    List.of(5L, 0L),
                    List.of(0L, 0L)));
            Path lastFile = MessageWalFiles.filePath(
                    walRoot, MessageWalKind.ORDER, slot, 5L, 8L);

            try (var aeron = AeronSupport.connect(aeronDir)) {
                WalService first = WalService.start(
                        aeron, CHANNEL, topology, walRoot, 4);
                try {
                    assertThat(first.orderSequence(slot)).isEqualTo(5L);
                    assertThat(first.consumedSequence(
                            slot, WalBatchRecord.TypeSource.ORDER_INSERT)).isEqualTo(5L);
                    assertThat(first.consumedSequence(
                            slot, WalBatchRecord.TypeSource.ORDER_UPDATE)).isEqualTo(4L);
                    assertThat(first.consumedSequence(
                            slot, WalConsumedMsgType.ORDER_CANCEL)).isZero();
                    assertThat(first.distributedSequence(WalConsumedModel.ORDER_SLOT, slot))
                            .isEqualTo(5L);
                    assertThat(first.consumedTrackerErrorCount()).isZero();
                    assertThat(first.errorCount()).isZero();
                    assertThat(new MessageWalReader(
                            walRoot, MessageWalKind.ORDER, slot).readFile(lastFile).batches())
                            .extracting(WalBatchRecord::sequence)
                            .containsExactly(5L);
                    assertThat(WalConsumedCommitLog.last(walRoot).progress()).contains(
                            new WalConsumedProgress(
                                    slot, WalBatchRecord.TypeSource.ORDER_INSERT, 5L),
                            new WalConsumedProgress(
                                    slot, WalBatchRecord.TypeSource.ORDER_UPDATE, 4L));
                } finally {
                    first.close();
                }

                // 再次重启只使用同一份全局 commit：边界与前缀一致，不重复增长/不复活 seq=6。
                WalService second = WalService.start(
                        aeron, CHANNEL, topology, walRoot, 4);
                try {
                    assertThat(second.orderSequence(slot)).isEqualTo(5L);
                    assertThat(second.consumedSequence(
                            slot, WalBatchRecord.TypeSource.ORDER_INSERT)).isEqualTo(5L);
                    assertThat(second.consumedSequence(
                            slot, WalBatchRecord.TypeSource.ORDER_UPDATE)).isEqualTo(4L);
                    assertThat(second.distributedSequence(WalConsumedModel.ORDER_SLOT, slot))
                            .isEqualTo(5L);
                    assertThat(second.consumedTrackerErrorCount()).isZero();
                    assertThat(new MessageWalReader(
                            walRoot, MessageWalKind.ORDER, slot).readFile(lastFile).batches())
                            .extracting(WalBatchRecord::sequence)
                            .containsExactly(5L);
                } finally {
                    second.close();
                }
                assertThat(WalConsumedStartup.loadOrBootstrap(walRoot, 2, 2).progress())
                        .contains(new WalConsumedProgress(
                                slot, WalBatchRecord.TypeSource.ORDER_INSERT, 5L));
            }
        } finally {
            driver.close();
        }
    }

    @Test
    void walProcessRestartRestoresDistributedSequenceFromConsumedCommit() throws Exception {
        Path aeronDir = tempDir.resolve("aeron-distributed");
        Files.createDirectories(aeronDir);
        MediaDriver driver = MediaDriver.launch(new MediaDriver.Context()
                .aeronDirectoryName(aeronDir.toAbsolutePath().toString())
                .dirDeleteOnStart(true)
                .dirDeleteOnShutdown(true)
                .warnIfDirectoryExists(false));
        Path walRoot = tempDir.resolve("wal-distributed-restart");
        SlotStreamTopology topology = SlotStreamTopology.defaults();
        try (Aeron aeron = AeronSupport.connect(aeronDir)) {
            Subscription[] orderInputs = new Subscription[topology.orderSlotCount()];
            for (int slot = 0; slot < orderInputs.length; slot++) {
                orderInputs[slot] = aeron.addSubscription(
                        CHANNEL, topology.orderInsertStream(slot));
            }
            try {
                WalService first = WalService.start(aeron, CHANNEL, topology, walRoot);
                try (Publication submit = aeron.addPublication(
                        CHANNEL, topology.orderSubmitWalStream())) {
                    long deadline = System.nanoTime() + 5_000_000_000L;
                    while (!submit.isConnected() && System.nanoTime() < deadline) {
                        LockSupport.parkNanos(1_000_000L);
                    }
                    assertThat(submit.isConnected()).isTrue();
                    byte[] payload = OrderIngressCodec.encodeNewOrder(
                            1L,
                            new OrderRequest(
                                    1L, 202L, 1, Side.SELL.code(), (byte) 0,
                                    101L, 10L, "distributed-restart", 1L));
                    UnsafeBuffer buffer = new UnsafeBuffer(payload);
                    while (submit.offer(buffer, 0, payload.length) < 0L) {
                        LockSupport.parkNanos(1_000_000L);
                    }
                    long waitDeadline = System.nanoTime() + 5_000_000_000L;
                    while (first.distributedSequence(WalConsumedModel.ORDER_SLOT, 1) < 1L
                            && System.nanoTime() < waitDeadline) {
                        LockSupport.parkNanos(1_000_000L);
                    }
                    assertThat(first.distributedSequence(WalConsumedModel.ORDER_SLOT, 1))
                            .isEqualTo(1L);
                    assertThat(WalConsumedCommitLog.last(walRoot).orderDistributed())
                            .containsExactly(0L, 1L);
                } finally {
                    first.close();
                }

                WalService restarted = WalService.start(aeron, CHANNEL, topology, walRoot);
                try {
                    assertThat(restarted.distributedSequence(
                            WalConsumedModel.ORDER_SLOT, 1)).isEqualTo(1L);
                    assertThat(restarted.orderSequence(1)).isEqualTo(1L);
                    var snapshot = restarted.requestRestart(WalConsumedModel.ORDER_SLOT, 1);
                    assertThat(snapshot.distributedSequence()).isEqualTo(1L);
                    restarted.completeRestart(WalConsumedModel.ORDER_SLOT, 1);
                } finally {
                    restarted.close();
                }
            } finally {
                for (Subscription orderInput : orderInputs) {
                    orderInput.close();
                }
            }
        } finally {
            driver.close();
        }
    }

    @Test
    void restartReplaysFromBackupToWalCommittedProgressWhenDistributedAndAppliedLag()
            throws Exception {
        Path aeronDir = tempDir.resolve("aeron-committed-replay");
        Files.createDirectories(aeronDir);
        MediaDriver driver = MediaDriver.launch(new MediaDriver.Context()
                .aeronDirectoryName(aeronDir.toAbsolutePath().toString())
                .dirDeleteOnStart(true)
                .dirDeleteOnShutdown(true)
                .warnIfDirectoryExists(false));
        Path walRoot = tempDir.resolve("wal-committed-replay");
        SlotStreamTopology topology = SlotStreamTopology.defaults();
        int slot = 0;
        try (Aeron aeron = AeronSupport.connect(aeronDir)) {
            // 四个 Account 批次已提交到 WAL：committed progress=4；
            // 生产侧 applied=2、distributed=2（提交后尚未分发/执行 3、4 即崩溃）。
            writeAccountBatches(walRoot, 4);
            WalConsumedCommitLog.append(walRoot, new WalConsumedCommit(
                    1L,
                    List.of(new WalConsumedProgress(
                            slot, WalConsumedMsgType.ACCOUNT, 4L)),
                    List.of(
                            new WalAccountAppliedSnapshot(2L, List.of()),
                            WalAccountAppliedSnapshot.EMPTY),
                    List.of(0L, 0L),
                    List.of(2L, 0L)));
            InMemoryBackupAdminPort admin = new InMemoryBackupAdminPort();
            Path backupDir = tempDir.resolve("backup-committed-replay");
            Files.createDirectories(backupDir);
            Path backupFile = backupDir.resolve("account-0-backup-2.json");
            Files.writeString(backupFile, "state-2", StandardCharsets.UTF_8);
            admin.saveRecords(List.of(new BackupRecord(
                    BackupModule.ACCOUNT,
                    slot,
                    backupFile.toAbsolutePath().toString(),
                    "account-0-wal-1-1000.bin",
                    0L,
                    2L)));

            WalService service = WalService.start(
                    aeron, CHANNEL, topology, walRoot, 4);
            WalConsumedQueryServer applyServer = WalConsumedQueryServer.start(
                    aeron, CHANNEL,
                    WalConsumedQueryCodec.DEFAULT_QUERY_STREAM,
                    WalConsumedQueryCodec.DEFAULT_REPLY_STREAM,
                    service);
            WalConsumedQueryServer completeServer =
                    WalConsumedQueryServer.startForRestartCompletion(
                            aeron, CHANNEL,
                            WalConsumedQueryServer.DEFAULT_RESTART_COMPLETE_QUERY_STREAM,
                            WalConsumedQueryServer.DEFAULT_RESTART_COMPLETE_REPLY_STREAM,
                            service);
            try (AeronWalRestartControl control =
                         AeronWalRestartControl.open(aeron, CHANNEL, 3_000L)) {
                List<String> events = new ArrayList<>();
                List<String> flushed = new ArrayList<>();
                WalRestartReplayer.Target<String> target =
                        new WalRestartReplayer.Target<>() {
                            @Override
                            public void restoreGenesis() {
                                events.add("genesis");
                            }

                            @Override
                            public void restoreBackup(BackupRecord record, String backupJson) {
                                events.add("restore:" + backupJson);
                            }

                            @Override
                            public void replay(WalBatchRecord batch, Consumer<String> outputs) {
                                events.add("replay:" + batch.sequence());
                                for (byte[] record : batch.records()) {
                                    outputs.accept(new String(record, StandardCharsets.UTF_8));
                                }
                            }
                        };
                WalRestartReplayer<String> replayer = new WalRestartReplayer<>(
                        control,
                        admin,
                        BackupModule.ACCOUNT,
                        slot,
                        walRoot,
                        target,
                        () -> events.add("clear"),
                        output -> {
                            events.add("flush:" + output);
                            flushed.add(output);
                        });

                WalRestartReplayer.Result result = replayer.replay();

                assertThat(result.consumedSeq()).isEqualTo(2L);
                assertThat(result.distributedSeq()).isEqualTo(2L);
                assertThat(result.committedSeq()).isEqualTo(4L);
                assertThat(result.backupSeq()).isEqualTo(2L);
                assertThat(result.restoredFromBackup()).isTrue();
                // 备份位点 2 与 committed progress 4 之间的 3、4 从 WAL 文件读取回放。
                assertThat(result.replayedBatches()).isEqualTo(2);
                assertThat(result.replayedRecords()).isEqualTo(2);
                assertThat(result.bufferedOutputs()).isEqualTo(2);
                assertThat(result.flushedOutputs()).isEqualTo(2);
                assertThat(flushed).containsExactly("a3", "a4");
                assertThat(events).containsExactly(
                        "restore:state-2",
                        "replay:3",
                        "replay:4",
                        "clear",
                        "flush:a3",
                        "flush:a4");
            } finally {
                applyServer.close();
                completeServer.close();
                service.close();
            }
        } finally {
            driver.close();
        }
    }

    private static void writeAccountBatches(Path walRoot, int count) throws Exception {
        try (MessageWalWriter writer =
                new MessageWalWriter(walRoot, MessageWalKind.ACCOUNT, 0, 16)) {
            for (int i = 1; i <= count; i++) {
                writer.appendBatch(WalBatchRecord.of(
                        i, 0, WalBatchRecord.TypeSource.ACCOUNT,
                        List.of(("a" + i).getBytes(StandardCharsets.UTF_8))));
            }
            writer.commit();
        }
    }

    private static void writeSixBatches(Path walRoot) throws Exception {
        List<WalBatchRecord.TypeSource> types = List.of(
                WalBatchRecord.TypeSource.ORDER_INSERT,
                WalBatchRecord.TypeSource.ORDER_UPDATE,
                WalBatchRecord.TypeSource.ORDER_INSERT,
                WalBatchRecord.TypeSource.ORDER_UPDATE,
                WalBatchRecord.TypeSource.ORDER_INSERT,
                WalBatchRecord.TypeSource.ORDER_INSERT);
        try (MessageWalWriter writer =
                new MessageWalWriter(walRoot, MessageWalKind.ORDER, 0, 4)) {
            for (int i = 0; i < types.size(); i++) {
                long sequence = i + 1L;
                writer.appendBatch(WalBatchRecord.of(
                        sequence, 0, types.get(i),
                        List.of(("payload-" + sequence).getBytes(
                                java.nio.charset.StandardCharsets.UTF_8))));
            }
            writer.commit();
        }
    }
}
