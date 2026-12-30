package com.exchange.wal.restart;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.exchange.common.api.WalConsumedModel;
import com.exchange.common.api.WalConsumedQueryResult;
import com.exchange.common.backup.BackupModule;
import com.exchange.common.backup.BackupRecord;
import com.exchange.common.backup.InMemoryBackupAdminPort;
import com.exchange.common.rpc.FreezeAckBatchRecordCodec;
import com.exchange.wal.MessageWalKind;
import com.exchange.wal.MessageWalWriter;
import com.exchange.wal.WalBatchRecord;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.function.Consumer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** 重启回放编排：备份水位、状态回放到已分发点、产出暂存及完成通知后的顺序投递。 */
class WalRestartReplayerTest {

    @TempDir
    Path tempDir;

    @Test
    void replaysFromEligibleBackupAndBuffersOutputsBeyondPerLaneConsumed() throws Exception {
        Path walRoot = tempDir.resolve("wal");
        writeOrderWal(
                walRoot,
                batch(1, WalBatchRecord.TypeSource.ORDER_INSERT, "i1"),
                batch(2, WalBatchRecord.TypeSource.ORDER_INSERT, "i2"),
                batch(3, WalBatchRecord.TypeSource.ORDER_INSERT, "i3"),
                batch(4, WalBatchRecord.TypeSource.ORDER_UPDATE, "u4"),
                batch(5, WalBatchRecord.TypeSource.ORDER_INSERT, "i5"),
                batch(6, WalBatchRecord.TypeSource.ORDER_UPDATE, "u6"));

        InMemoryBackupAdminPort admin = new InMemoryBackupAdminPort();
        Path backupDir = tempDir.resolve("backup");
        Files.createDirectories(backupDir);
        admin.saveRecords(List.of(
                backup(backupDir, 1L),
                backup(backupDir, 2L),
                backup(backupDir, 5L)));

        List<String> events = new ArrayList<>();
        FakeControl control = new FakeControl(
                WalConsumedQueryResult.orderSlot(0, 3L, 4L, 0L, 0L, 6L), events);
        RecordingTarget target = new RecordingTarget(events);
        List<String> flushed = new ArrayList<>();
        WalRestartReplayer<String> replayer = new WalRestartReplayer<>(
                control,
                admin,
                BackupModule.ORDER,
                0,
                walRoot,
                target,
                () -> events.add("clear"),
                output -> {
                    events.add("flush:" + output);
                    flushed.add(output);
                },
                1);

        WalRestartReplayer.Result result = replayer.replay();

        assertThat(result.consumedSeq()).isEqualTo(3L);
        assertThat(result.distributedSeq()).isEqualTo(6L);
        // 旧响应无 walCommittedSeq 字段时回退为 distributedSeq，保持旧行为。
        assertThat(result.committedSeq()).isEqualTo(6L);
        assertThat(result.backupSeq()).isEqualTo(2L);
        assertThat(result.restoredFromBackup()).isTrue();
        assertThat(result.replayedBatches()).isEqualTo(4);
        assertThat(result.replayedRecords()).isEqualTo(4);
        assertThat(result.bufferedOutputs()).isEqualTo(2);
        assertThat(result.flushedOutputs()).isEqualTo(2);
        assertThat(target.restoredState).isEqualTo("state-2");
        assertThat(flushed).containsExactly("i5", "u6");
        assertThat(replayer.pendingOutputs()).isEmpty();
        // 序列 5 的备份虽在表中，但超过安全上界 3，不能选它。所有步骤也必须按序发生：
        // 状态回放完 → 清空队列 → 通知 WAL 开闸 → 才把本地暂存产出写入 Aeron。
        assertThat(events).containsExactly(
                "request",
                "restore:state-2",
                "replay:3",
                "replay:4",
                "replay:5",
                "replay:6",
                "clear",
                "complete",
                "flush:i5",
                "flush:u6");
    }

    @Test
    void accountReplayStartsFromGenesisWhenNoBackupAndKeepsRemainingOutputsOnFlushFailure()
            throws Exception {
        Path walRoot = tempDir.resolve("wal");
        writeAccountWal(
                walRoot,
                accountBatch(1, "a1"),
                accountBatch(2, "a2"),
                accountBatch(3, "a3"),
                accountBatch(4, "a4"));

        List<String> events = new ArrayList<>();
        FakeControl control = new FakeControl(
                WalConsumedQueryResult.accountSlot(0, 2L, 4L), events);
        RecordingTarget target = new RecordingTarget(events);
        List<String> successfulWrites = new ArrayList<>();
        int[] flushAttempts = {0};
        WalRestartReplayer<String> replayer = new WalRestartReplayer<>(
                control,
                new InMemoryBackupAdminPort(),
                BackupModule.ACCOUNT,
                0,
                walRoot,
                target,
                () -> events.add("clear"),
                output -> {
                    flushAttempts[0]++;
                    events.add("flush-try:" + output);
                    if (flushAttempts[0] == 2) {
                        throw new IllegalStateException("aeron is not writable");
                    }
                    successfulWrites.add(output);
                });

        assertThatThrownBy(replayer::replay)
                .isInstanceOf(WalRestartReplayer.OutputFlushException.class)
                .hasMessageContaining("remainingOutputs=1")
                .hasCauseInstanceOf(IllegalStateException.class);

        assertThat(target.genesisRestored).isTrue();
        assertThat(target.restoredState).isEqualTo("genesis");
        assertThat(control.completeCalls).isEqualTo(1);
        assertThat(successfulWrites).containsExactly("a3");
        assertThat(replayer.pendingOutputs()).containsExactly("a4");
        // 第二次写入失败后正常消费流程仍不能启动；重试只补写剩余的一条，不重复第一条。
        replayer.flushPendingOutputs();
        assertThat(successfulWrites).containsExactly("a3", "a4");
        assertThat(replayer.pendingOutputs()).isEmpty();
        assertThat(events).containsExactly(
                "request",
                "genesis",
                "replay:1",
                "replay:2",
                "replay:3",
                "replay:4",
                "clear",
                "complete",
                "flush-try:a3",
                "flush-try:a4",
                "flush-try:a4");
    }

    @Test
    void bytePayloadFlusherAutomaticallyReceivesWatermarkNeutralControlRecords()
            throws Exception {
        Path walRoot = tempDir.resolve("wal");
        writeAccountWal(walRoot, accountBatch(1, "a1"), accountBatch(2, "a2"));
        List<String> events = new ArrayList<>();
        FakeControl control = new FakeControl(
                WalConsumedQueryResult.accountSlot(0, 0L, 2L), events);
        WalRestartReplayer.Target<byte[]> target = new WalRestartReplayer.Target<>() {
            @Override
            public void restoreGenesis() {
            }

            @Override
            public void restoreBackup(BackupRecord record, String backupJson) {
                throw new AssertionError("no backup was registered");
            }

            @Override
            public void replay(WalBatchRecord batch, Consumer<byte[]> outputs) {
                outputs.accept(FreezeAckBatchRecordCodec.encode(
                        0, batch.sequence(), batch.recordCount()));
            }
        };
        List<Integer> flushedCounts = new ArrayList<>();
        WalRestartReplayer<byte[]> replayer = new WalRestartReplayer<>(
                control,
                new InMemoryBackupAdminPort(),
                BackupModule.ACCOUNT,
                0,
                walRoot,
                target,
                () -> events.add("clear"),
                output -> flushedCounts.add(
                        FreezeAckBatchRecordCodec.decode(output).consumedCount()));

        replayer.replay();

        assertThat(flushedCounts).containsExactly(0, 0);
        assertThat(events).containsExactly("request", "clear", "complete");
    }

    @Test
    void watermarkNeutralFlusherCanWrapAPayloadDelegate() {
        byte[][] received = new byte[1][];
        byte[] original =
                FreezeAckBatchRecordCodec.encode(0, 9L, 5);
        WalRestartReplayer.watermarkNeutralFlusher(output -> received[0] = output)
                .flush(original);
        assertThat(FreezeAckBatchRecordCodec.decode(received[0]).consumedCount()).isZero();
        assertThat(FreezeAckBatchRecordCodec.decode(original).consumedCount()).isEqualTo(5);
    }

    @Test
    void leavesGateClosedWhenWalCannotReachDistributedSequence() throws Exception {
        Path walRoot = tempDir.resolve("wal");
        writeOrderWal(
                walRoot,
                batch(1, WalBatchRecord.TypeSource.ORDER_INSERT, "i1"),
                batch(2, WalBatchRecord.TypeSource.ORDER_UPDATE, "u2"),
                batch(3, WalBatchRecord.TypeSource.ORDER_INSERT, "i3"));
        List<String> events = new ArrayList<>();
        FakeControl control = new FakeControl(
                WalConsumedQueryResult.orderSlot(0, 1L, 1L, 0L, 0L, 4L), events);
        WalRestartReplayer<String> replayer = new WalRestartReplayer<>(
                control,
                new InMemoryBackupAdminPort(),
                BackupModule.ORDER,
                0,
                walRoot,
                new RecordingTarget(events),
                () -> events.add("clear"),
                output -> events.add("flush:" + output));

        assertThatThrownBy(replayer::replay)
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("did not reach committed sequence");

        assertThat(control.requestCalls).isEqualTo(1);
        assertThat(control.completeCalls).isZero();
        assertThat(events).doesNotContain("clear", "complete");
        assertThat(events.stream().noneMatch(event -> event.startsWith("flush:"))).isTrue();
    }

    @Test
    void replaysToWalCommittedProgressWhenDistributedLagsAndReadsGapFromWalFiles()
            throws Exception {
        Path walRoot = tempDir.resolve("wal");
        writeAccountWal(
                walRoot,
                accountBatch(1, "a1"),
                accountBatch(2, "a2"),
                accountBatch(3, "a3"),
                accountBatch(4, "a4"));
        InMemoryBackupAdminPort admin = new InMemoryBackupAdminPort();
        Path backupDir = tempDir.resolve("backup");
        Files.createDirectories(backupDir);
        admin.saveRecords(List.of(
                accountBackup(backupDir, 2L),
                accountBackup(backupDir, 3L)));

        // applied=2、distributed=2，但 WAL committed progress 已到 4：
        // 备份只能选 <= min(2,2,4)=2；3、4 必须从 WAL 文件补读并补发产出（> applied）。
        List<String> events = new ArrayList<>();
        FakeControl control = new FakeControl(
                WalConsumedQueryResult.accountSlot(0, 2L, 2L, 4L), events);
        RecordingTarget target = new RecordingTarget(events);
        List<String> flushed = new ArrayList<>();
        WalRestartReplayer<String> replayer = new WalRestartReplayer<>(
                control,
                admin,
                BackupModule.ACCOUNT,
                0,
                walRoot,
                target,
                () -> events.add("clear"),
                output -> {
                    events.add("flush:" + output);
                    flushed.add(output);
                },
                1);

        WalRestartReplayer.Result result = replayer.replay();

        assertThat(result.consumedSeq()).isEqualTo(2L);
        assertThat(result.distributedSeq()).isEqualTo(2L);
        assertThat(result.committedSeq()).isEqualTo(4L);
        assertThat(result.backupSeq()).isEqualTo(2L);
        assertThat(result.restoredFromBackup()).isTrue();
        assertThat(result.replayedBatches()).isEqualTo(2);
        assertThat(result.bufferedOutputs()).isEqualTo(2);
        assertThat(result.flushedOutputs()).isEqualTo(2);
        assertThat(flushed).containsExactly("a3", "a4");
        assertThat(events).containsExactly(
                "request",
                "restore:state-2",
                "replay:3",
                "replay:4",
                "clear",
                "complete",
                "flush:a3",
                "flush:a4");
    }

    @Test
    void replaysCommittedProgressFromGenesisWhenDistributedAndAppliedAreZero()
            throws Exception {
        Path walRoot = tempDir.resolve("wal");
        writeAccountWal(
                walRoot,
                accountBatch(1, "a1"),
                accountBatch(2, "a2"),
                accountBatch(3, "a3"));
        List<String> events = new ArrayList<>();
        FakeControl control = new FakeControl(
                WalConsumedQueryResult.accountSlot(0, 0L, 0L, 3L), events);
        RecordingTarget target = new RecordingTarget(events);
        List<String> flushed = new ArrayList<>();
        WalRestartReplayer<String> replayer = new WalRestartReplayer<>(
                control,
                new InMemoryBackupAdminPort(),
                BackupModule.ACCOUNT,
                0,
                walRoot,
                target,
                () -> events.add("clear"),
                output -> {
                    events.add("flush:" + output);
                    flushed.add(output);
                });

        WalRestartReplayer.Result result = replayer.replay();

        // 第一批提交后尚未分发（distributed=applied=0）也能按 committed progress 恢复并产出。
        assertThat(result.consumedSeq()).isZero();
        assertThat(result.distributedSeq()).isZero();
        assertThat(result.committedSeq()).isEqualTo(3L);
        assertThat(target.genesisRestored).isTrue();
        assertThat(result.replayedBatches()).isEqualTo(3);
        assertThat(result.bufferedOutputs()).isEqualTo(3);
        assertThat(flushed).containsExactly("a1", "a2", "a3");
        assertThat(control.completeCalls).isEqualTo(1);
    }

    @Test
    void refusesWhenWalCommittedProgressIsBehindDistributedSequence() throws Exception {
        Path walRoot = tempDir.resolve("wal");
        writeAccountWal(walRoot, accountBatch(1, "a1"), accountBatch(2, "a2"));
        List<String> events = new ArrayList<>();
        FakeControl control = new FakeControl(
                WalConsumedQueryResult.accountSlot(0, 1L, 2L, 1L), events);
        WalRestartReplayer<String> replayer = new WalRestartReplayer<>(
                control,
                new InMemoryBackupAdminPort(),
                BackupModule.ACCOUNT,
                0,
                walRoot,
                new RecordingTarget(events),
                () -> events.add("clear"),
                output -> events.add("flush:" + output));

        assertThatThrownBy(replayer::replay)
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("committed progress is behind");
        assertThat(events).containsExactly("request");
        assertThat(control.completeCalls).isZero();
    }

    @Test
    void refusesGenesisReplayWhenBothWatermarksAreZeroButDurableDataExists() throws Exception {
        Path walRoot = tempDir.resolve("wal");
        writeAccountWal(walRoot, accountBatch(1, "a1"));
        List<String> events = new ArrayList<>();
        FakeControl control = new FakeControl(
                WalConsumedQueryResult.accountSlot(0, 0L, 0L), events);
        WalRestartReplayer<String> replayer = new WalRestartReplayer<>(
                control,
                new InMemoryBackupAdminPort(),
                BackupModule.ACCOUNT,
                0,
                walRoot,
                new RecordingTarget(events),
                () -> events.add("clear"),
                output -> events.add("flush:" + output));

        assertThatThrownBy(replayer::replay)
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("watermarks are unavailable");

        assertThat(events).containsExactly("request");
        assertThat(control.completeCalls).isZero();
    }

    private static BackupRecord backup(Path backupDir, long sequence) throws Exception {
        Path path = backupDir.resolve("order-0-backup-" + sequence + ".json");
        Files.writeString(path, "state-" + sequence, StandardCharsets.UTF_8);
        return new BackupRecord(
                BackupModule.ORDER,
                0,
                path.toAbsolutePath().toString(),
                "order-0-wal-1-1000.bin",
                0L,
                sequence);
    }

    private static BackupRecord accountBackup(Path backupDir, long sequence) throws Exception {
        Path path = backupDir.resolve("account-0-backup-" + sequence + ".json");
        Files.writeString(path, "state-" + sequence, StandardCharsets.UTF_8);
        return new BackupRecord(
                BackupModule.ACCOUNT,
                0,
                path.toAbsolutePath().toString(),
                "account-0-wal-1-1000.bin",
                0L,
                sequence);
    }

    private static WalBatchRecord batch(
            long sequence, WalBatchRecord.TypeSource type, String payload) {
        return WalBatchRecord.of(
                sequence, 0, type,
                List.of(payload.getBytes(StandardCharsets.UTF_8)));
    }

    private static WalBatchRecord accountBatch(long sequence, String payload) {
        return batch(sequence, WalBatchRecord.TypeSource.ACCOUNT, payload);
    }

    private static void writeOrderWal(Path walRoot, WalBatchRecord... batches) {
        writeWal(walRoot, MessageWalKind.ORDER, batches);
    }

    private static void writeAccountWal(Path walRoot, WalBatchRecord... batches) {
        writeWal(walRoot, MessageWalKind.ACCOUNT, batches);
    }

    private static void writeWal(
            Path walRoot, MessageWalKind kind, WalBatchRecord... batches) {
        try (MessageWalWriter writer = new MessageWalWriter(
                walRoot, kind, 0, 1_000, 1_000_000, 1_000_000)) {
            for (WalBatchRecord batch : batches) {
                writer.appendBatch(batch);
            }
        }
    }

    private static final class FakeControl implements WalRestartReplayer.Control {

        private final WalConsumedQueryResult snapshot;
        private final List<String> events;
        private int requestCalls;
        private int completeCalls;

        FakeControl(WalConsumedQueryResult snapshot, List<String> events) {
            this.snapshot = snapshot;
            this.events = events;
        }

        @Override
        public WalConsumedQueryResult requestRestart(WalConsumedModel model, int slot) {
            requestCalls++;
            events.add("request");
            assertThat(model).isEqualTo(snapshot.model());
            assertThat(slot).isEqualTo(snapshot.slot());
            return snapshot;
        }

        @Override
        public WalConsumedQueryResult completeRestart(WalConsumedModel model, int slot) {
            completeCalls++;
            events.add("complete");
            assertThat(model).isEqualTo(snapshot.model());
            assertThat(slot).isEqualTo(snapshot.slot());
            return snapshot;
        }
    }

    private static final class RecordingTarget implements WalRestartReplayer.Target<String> {

        private final List<String> events;
        private String restoredState;
        private boolean genesisRestored;

        RecordingTarget(List<String> events) {
            this.events = events;
        }

        @Override
        public void restoreGenesis() {
            genesisRestored = true;
            restoredState = "genesis";
            events.add("genesis");
        }

        @Override
        public void restoreBackup(BackupRecord record, String backupJson) {
            restoredState = backupJson;
            events.add("restore:" + backupJson);
        }

        @Override
        public void replay(WalBatchRecord batch, Consumer<String> outputs) {
            events.add("replay:" + batch.sequence());
            for (byte[] record : batch.records()) {
                outputs.accept(new String(record, StandardCharsets.UTF_8));
            }
        }
    }
}
