package com.exchange.wal.consumed;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.exchange.wal.MessageWalFiles;
import com.exchange.wal.MessageWalKind;
import com.exchange.wal.MessageWalReader;
import com.exchange.wal.MessageWalWriter;
import com.exchange.wal.WalBatchRecord;
import com.exchange.wal.WalCorruptionException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * 全局 consumed.commit 的恢复语义：commit 说已提交的必须在 WAL 中存在；WAL 超过 commit
 * 边界的是未提交尾部，按边界截断。
 */
class WalConsumedRecoveryTest {

    private static final WalBatchRecord.TypeSource INSERT =
            WalBatchRecord.TypeSource.ORDER_INSERT;
    private static final WalBatchRecord.TypeSource UPDATE =
            WalBatchRecord.TypeSource.ORDER_UPDATE;
    private static final MessageWalKind ORDER = MessageWalKind.ORDER;

    @TempDir
    Path tempDir;

    @Test
    void truncatesWalTailBeyondGlobalCommittedBoundaryBeforeWriterOpens() throws Exception {
        Path root = tempDir.resolve("wal-tail");
        List<WalBatchRecord.TypeSource> types =
                List.of(INSERT, UPDATE, INSERT, UPDATE, INSERT, INSERT);
        writeWal(root, types, 1_000);
        try (WalConsumedTracker tracker = new WalConsumedTracker(root, 1, 0)) {
            tracker.start();
            tracker.commitProgress(List.of(
                    new WalConsumedProgress(0, INSERT, 3L),
                    new WalConsumedProgress(0, UPDATE, 4L)));
        }
        WalConsumedCommit commit = WalConsumedStartup.loadOrBootstrap(root, 1, 0);
        assertThat(commit.progress()).contains(
                new WalConsumedProgress(0, INSERT, 3L),
                new WalConsumedProgress(0, UPDATE, 4L));

        WalConsumedStartup.truncateToCommitted(root, commit, 1, 0);
        assertThat(new MessageWalReader(root, ORDER, 0)
                .readFile(MessageWalFiles.files(root, ORDER, 0).get(0).path()).batches())
                .extracting(WalBatchRecord::sequence)
                .containsExactly(1L, 2L, 3L, 4L);
        try (MessageWalWriter writer = new MessageWalWriter(root, ORDER, 0, 1_000)) {
            assertThat(writer.lastSequence()).isEqualTo(4L);
            writer.appendBatch(batch(5L, UPDATE));
            writer.commit();
        }
        assertThat(new MessageWalReader(root, ORDER, 0)
                .readFile(MessageWalFiles.files(root, ORDER, 0).get(0).path()).batches())
                .extracting(WalBatchRecord::sequence)
                .containsExactly(1L, 2L, 3L, 4L, 5L);
    }

    @Test
    void zeroCommittedBoundaryDeletesWhollyUncommittedWal() throws Exception {
        Path root = tempDir.resolve("wal-uncommitted");
        writeWal(root, List.of(INSERT, UPDATE, INSERT), 1_000);
        WalConsumedTracker tracker = new WalConsumedTracker(root, 1, 0);
        tracker.start();
        WalConsumedCommit commit = WalConsumedStartup.loadOrBootstrap(root, 1, 0);
        WalConsumedStartup.truncateToCommitted(root, commit, 1, 0);
        tracker.close();
        assertThat(WalConsumedCommitLog.last(root).progress())
                .filteredOn(item -> item.slotSource() == 0
                        && item.walKind() == ORDER)
                .allMatch(item -> item.sequence() == 0L);
        assertThat(MessageWalFiles.files(root, ORDER, 0)).isEmpty();
    }

    @Test
    void missingOrCorruptCommittedPrefixIsAnErrorAndNeverRollsBackCommit() throws Exception {
        Path root = tempDir.resolve("wal-missing");
        writeWal(root, List.of(INSERT, UPDATE, INSERT), 1_000);
        try (WalConsumedTracker tracker = new WalConsumedTracker(root, 1, 0)) {
            tracker.start();
            tracker.commitProgress(List.of(
                    new WalConsumedProgress(0, INSERT, 2L),
                    new WalConsumedProgress(0, UPDATE, 1L)));
        }
        WalConsumedCommit before = WalConsumedCommitLog.last(root);
        Path file = MessageWalFiles.files(root, ORDER, 0).get(0).path();
        Files.write(file, new byte[]{1, 2, 3}); // 已提交前缀被尾部垃圾污染也不允许跳过
        // 删除整个 WAL 文件同样必须失败，而不是把 commit 回退为未提交。
        Files.delete(file);
        assertThatThrownBy(() -> WalConsumedStartup.truncateToCommitted(
                root, before, 1, 0))
                .isInstanceOf(WalCorruptionException.class)
                .hasMessageContaining("missing");
        assertThat(WalConsumedCommitLog.last(root)).isEqualTo(before);
    }

    @Test
    void committedChannelVectorMustMatchTheActualWalPrefix() throws Exception {
        Path root = tempDir.resolve("wal-mismatch");
        writeWal(root, List.of(INSERT, UPDATE, INSERT), 1_000);
        try (WalConsumedTracker tracker = new WalConsumedTracker(root, 1, 0)) {
            tracker.start();
            // WAL 中 seq=1,3 是 INSERT、seq=2 是 UPDATE；错误地宣称 seq=2 也是 INSERT。
            tracker.commitProgress(List.of(
                    new WalConsumedProgress(0, INSERT, 2L),
                    new WalConsumedProgress(0, UPDATE, 3L)));
        }
        WalConsumedCommit commit = WalConsumedCommitLog.last(root);
        assertThatThrownBy(() -> WalConsumedStartup.truncateToCommitted(
                root, commit, 1, 0))
                .isInstanceOf(WalCorruptionException.class)
                .hasMessageContaining("does not match consumed commit");
    }

    @Test
    void bootstrapsLegacyWalOnlyOnceThenUsesGlobalCommitAsSoleAuthority() throws Exception {
        Path root = tempDir.resolve("wal-bootstrap");
        writeWal(root, List.of(INSERT, UPDATE), 1_000);
        WalConsumedCommit baseline = WalConsumedStartup.loadOrBootstrap(root, 1, 0);
        assertThat(baseline.commitSeq()).isEqualTo(1L);
        assertThat(baseline.progress()).contains(
                new WalConsumedProgress(0, INSERT, 1L),
                new WalConsumedProgress(0, UPDATE, 2L));
        assertThat(WalConsumedCommitLog.path(root)).exists();

        // 全局日志存在后，即使旧 WAL 又多了记录也不得用“全量扫描”来追认提交。
        try (MessageWalWriter writer = new MessageWalWriter(root, ORDER, 0, 1_000)) {
            writer.appendBatch(batch(3L, UPDATE));
            writer.commit();
        }
        WalConsumedCommit reloaded = WalConsumedStartup.loadOrBootstrap(root, 1, 0);
        assertThat(reloaded).isEqualTo(baseline);
        WalConsumedStartup.truncateToCommitted(root, reloaded, 1, 0);
        assertThat(new MessageWalReader(root, ORDER, 0)
                .readFile(MessageWalFiles.files(root, ORDER, 0).get(0).path()).batches())
                .extracting(WalBatchRecord::sequence)
                .containsExactly(1L, 2L);
    }

    private static void writeWal(
            Path root,
            List<WalBatchRecord.TypeSource> types,
            int batchRecordsPerFile) throws Exception {
        try (MessageWalWriter writer =
                new MessageWalWriter(root, ORDER, 0, batchRecordsPerFile)) {
            for (int i = 0; i < types.size(); i++) {
                writer.appendBatch(batch(i + 1L, types.get(i)));
            }
            writer.commit();
        }
    }

    private static WalBatchRecord batch(long sequence, WalBatchRecord.TypeSource type) {
        return WalBatchRecord.of(
                sequence, 0, type, List.of(new byte[]{(byte) sequence}));
    }
}
