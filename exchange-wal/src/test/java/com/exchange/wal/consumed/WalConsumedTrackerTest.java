package com.exchange.wal.consumed;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.exchange.wal.WalBatchRecord;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** 全局 consumed 提交：Disruptor 异步入队，由 tracker 线程合并批量写盘。 */
class WalConsumedTrackerTest {

    private static final long AWAIT_TIMEOUT_NANOS = 10_000_000_000L;

    @TempDir
    Path tempDir;

    @Test
    void commitsOneGlobalRecordForAllChannelsAndWritesNoPerSlotConsumedFiles()
            throws Exception {
        Path root = tempDir.resolve("wal");
        WalConsumedTracker tracker = new WalConsumedTracker(root, 1, 2);
        tracker.start();
        try {
            WalConsumedCommit baseline = WalConsumedCommitLog.last(root);
            assertThat(baseline).isNotNull();
            assertThat(baseline.commitSeq()).isEqualTo(1L);
            assertThat(baseline.progress()).hasSize(6); // 1 Order Slot×4 + 2 Account Slot×1
            assertThat(baseline.progress()).allMatch(item -> item.sequence() == 0L);

            tracker.commitProgress(List.of(
                    new WalConsumedProgress(
                            0, WalBatchRecord.TypeSource.ORDER_INSERT, 3L),
                    new WalConsumedProgress(
                            0, WalConsumedMsgType.ORDER_UPDATE, 2L)));
            awaitAll(tracker);

            WalConsumedCommit first = WalConsumedCommitLog.last(root);
            assertThat(first.commitSeq()).isGreaterThanOrEqualTo(2L);
            assertThat(tracker.commitSequence()).isGreaterThanOrEqualTo(first.commitSeq());
            assertThat(tracker.lastConsumed(
                    0, WalBatchRecord.TypeSource.ORDER_INSERT)).isEqualTo(3L);
            assertThat(tracker.lastConsumed(
                    0, WalBatchRecord.TypeSource.ORDER_UPDATE)).isEqualTo(2L);
            assertThat(first.progress()).containsExactlyElementsOf(tracker.snapshot());
            assertThat(first.progress()).contains(
                    new WalConsumedProgress(0, WalBatchRecord.TypeSource.ORDER_INSERT, 3L),
                    new WalConsumedProgress(0, WalBatchRecord.TypeSource.ORDER_UPDATE, 2L),
                    new WalConsumedProgress(0, WalConsumedMsgType.ACCOUNT, 0L),
                    new WalConsumedProgress(1, WalConsumedMsgType.ACCOUNT, 0L));

            // 两个 Account Slot 的扇出事务必须在最早出现的同一个全局快照里一起推进。
            long seqBefore = tracker.commitSequence();
            tracker.commitProgress(List.of(
                    new WalConsumedProgress(0, WalConsumedMsgType.ACCOUNT, 1L),
                    new WalConsumedProgress(1, WalConsumedMsgType.ACCOUNT, 1L)));
            awaitAll(tracker);
            WalConsumedCommit fanout = WalConsumedCommitLog.scan(root).records().stream()
                    .filter(commit -> commit.commitSeq() > seqBefore
                            && (accountSequence(commit, 0) == 1L
                                    || accountSequence(commit, 1) == 1L))
                    .findFirst()
                    .orElseThrow();
            assertThat(accountSequence(fanout, 0)).isEqualTo(1L);
            assertThat(accountSequence(fanout, 1)).isEqualTo(1L);
            assertThat(tracker.snapshot()).contains(
                    new WalConsumedProgress(0, WalConsumedMsgType.ACCOUNT, 1L),
                    new WalConsumedProgress(1, WalConsumedMsgType.ACCOUNT, 1L));

            // 单文件：历史 *.consumed 文件一个都没有；root 下只有全局 commit 日志。
            assertThat(WalConsumedFiles.files(root)).isEmpty();
            try (var entries = Files.list(root)) {
                assertThat(entries.map(path -> path.getFileName().toString()).toList())
                        .containsExactly(WalConsumedCommitLog.FILE_NAME);
            }
            assertThat(tracker.errorCount()).isZero();
        } finally {
            tracker.close();
        }
    }

    @Test
    void appliedSnapshotLivesInTheSameGlobalRecordAndOnlyAppliedUpdatePreservesProgress() {
        Path root = tempDir.resolve("wal-applied");
        WalConsumedTracker tracker = new WalConsumedTracker(root, 1, 1, 16, List.of());
        tracker.start();
        try {
            tracker.commitProgress(0, WalConsumedMsgType.ACCOUNT, 2L);
            tracker.recordFarc(0, 2L, List.of(new WalOrderAppliedProgress(0, 5L, 6L)));
            tracker.commitProgress(List.of());
            awaitAll(tracker);
            WalConsumedCommit first = WalConsumedCommitLog.last(root);
            assertThat(first.accountApplied()).containsExactly(
                    new WalAccountAppliedSnapshot(2L,
                            List.of(new WalOrderAppliedProgress(0, 5L, 6L))));
            assertThat(first.accountAppliedSeq(0)).isEqualTo(2L);
            assertThat(tracker.accountApplied(0)).isEqualTo(2L);
            assertThat(tracker.maxOrderInsertApplied(0)).isEqualTo(5L);
            assertThat(tracker.maxOrderUpdateApplied(0)).isEqualTo(6L);

            tracker.recordFarc(0, 3L, List.of(new WalOrderAppliedProgress(0, 7L, 8L)));
            long commitSeq = tracker.commitSequence();
            tracker.commitProgress(List.of());
            awaitAll(tracker);
            WalConsumedCommit second = WalConsumedCommitLog.last(root);
            assertThat(second.commitSeq()).isGreaterThan(commitSeq);
            assertThat(second.accountApplied()).containsExactly(
                    new WalAccountAppliedSnapshot(3L,
                            List.of(new WalOrderAppliedProgress(0, 7L, 8L))));
            assertThat(second.progress()).containsExactlyElementsOf(first.progress());
            assertThat(tracker.lastConsumed(0, WalConsumedMsgType.ACCOUNT)).isEqualTo(2L);
        } finally {
            tracker.close();
        }
    }

    @Test
    void restartLoadsTheSingleCommittedStateAndClosingPersistsFinalApplied() {
        Path root = tempDir.resolve("wal-restore");
        WalConsumedTracker tracker = new WalConsumedTracker(root, 1, 1, 16, List.of());
        tracker.start();
        tracker.commitProgress(0, WalBatchRecord.TypeSource.ORDER_INSERT, 1L);
        tracker.recordFarc(0, 4L,
                List.of(new WalOrderAppliedProgress(0, 1L, 0L)));
        tracker.close(); // close 先排空入队进度，再补写最终 applied

        WalConsumedCommit persisted = WalConsumedCommitLog.last(root);
        assertThat(persisted.progress()).contains(
                new WalConsumedProgress(0, WalBatchRecord.TypeSource.ORDER_INSERT, 1L));
        assertThat(persisted.accountApplied()).containsExactly(
                new WalAccountAppliedSnapshot(4L,
                        List.of(new WalOrderAppliedProgress(0, 1L, 0L))));

        WalConsumedTracker restarted = new WalConsumedTracker(
                root, 1, 1, 16, List.of());
        restarted.start();
        try {
            assertThat(restarted.lastConsumed(
                    0, WalBatchRecord.TypeSource.ORDER_INSERT)).isEqualTo(1L);
            assertThat(restarted.commitSequence()).isEqualTo(persisted.commitSeq());
            assertThat(restarted.snapshot()).containsAll(persisted.progress());
            assertThat(restarted.accountApplied(0)).isEqualTo(4L);
            assertThat(restarted.maxOrderInsertApplied(0)).isEqualTo(1L);
        } finally {
            restarted.close();
        }
    }

    @Test
    void distributedWatermarksArePersistedAndRestoredWithTheSameGlobalState() {
        Path root = tempDir.resolve("wal-distributed");
        WalConsumedTracker tracker = new WalConsumedTracker(root, 1, 1, 16, List.of());
        tracker.start();
        tracker.commitProgress(0, WalBatchRecord.TypeSource.ORDER_INSERT, 1L);
        tracker.recordOrderDistributed(0, 4L);
        tracker.recordAccountDistributed(0, 2L);
        awaitAll(tracker);
        try {
            WalConsumedCommit persisted = WalConsumedCommitLog.last(root);
            assertThat(persisted.orderDistributed()).containsExactly(4L);
            assertThat(persisted.accountDistributed()).containsExactly(2L);
            assertThat(tracker.orderDistributed(0)).isEqualTo(4L);
            assertThat(tracker.accountDistributed(0)).isEqualTo(2L);
            assertThat(persisted.progress()).contains(
                    new WalConsumedProgress(0, WalConsumedMsgType.ORDER_INSERT, 1L));

            int errorsBefore = (int) tracker.errorCount();
            tracker.recordOrderDistributed(0, 4L);
            awaitAll(tracker);
            assertThat(tracker.errorCount()).isEqualTo(errorsBefore + 1L);
            assertThat(tracker.orderDistributed(0)).isEqualTo(4L);
            assertThat(WalConsumedCommitLog.last(root).orderDistributed())
                    .containsExactly(4L);
        } finally {
            tracker.close();
        }

        WalConsumedTracker restarted = new WalConsumedTracker(root, 1, 1, 16, List.of());
        restarted.start();
        try {
            assertThat(restarted.orderDistributed(0)).isEqualTo(4L);
            assertThat(restarted.accountDistributed(0)).isEqualTo(2L);
            assertThat(restarted.lastConsumed(
                    0, WalBatchRecord.TypeSource.ORDER_INSERT)).isEqualTo(1L);
        } finally {
            restarted.close();
        }
    }

    @Test
    void rejectsUntrackedAndPreStartCommitsAndCountsAsyncSequenceErrors() {
        Path root = tempDir.resolve("wal-reject");
        WalConsumedTracker notStarted = new WalConsumedTracker(root, 1, 0);
        assertThatThrownBy(() -> notStarted.commitProgress(
                0, WalBatchRecord.TypeSource.ORDER_INSERT, 1L))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("not started");

        WalConsumedTracker tracker = new WalConsumedTracker(root, 1, 0);
        tracker.start();
        try {
            tracker.commitProgress(0, WalBatchRecord.TypeSource.ORDER_INSERT, 3L);
            awaitAll(tracker);
            int errorsBefore = (int) tracker.errorCount();
            tracker.commitProgress(
                    0, WalBatchRecord.TypeSource.ORDER_INSERT, 3L); // 异步拒绝，不抛给生产者
            awaitAll(tracker);
            assertThat(tracker.errorCount()).isEqualTo(errorsBefore + 1L);
            assertThat(tracker.lastConsumed(
                    0, WalBatchRecord.TypeSource.ORDER_INSERT)).isEqualTo(3L);
            assertThatThrownBy(() -> tracker.commitProgress(
                    1, WalBatchRecord.TypeSource.ORDER_INSERT, 1L))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("untracked");
            assertThat(tracker.lastConsumed(
                    0, WalBatchRecord.TypeSource.ORDER_INSERT)).isEqualTo(3L);
        } finally {
            tracker.close();
        }
    }

    @Test
    void queuedBurstCoalescesIntoSingleSnapshotsWithoutPerEventForce() {
        Path root = tempDir.resolve("wal-burst");
        int updates = 1_000;
        WalConsumedTracker tracker = new WalConsumedTracker(root, 1, 0, 16_384, List.of());
        tracker.start();
        try {
            for (int sequence = 1; sequence <= updates; sequence++) {
                tracker.commitProgress(
                        0, WalBatchRecord.TypeSource.ORDER_INSERT, sequence);
            }
            awaitAll(tracker);
            assertThat(tracker.lastConsumed(
                    0, WalBatchRecord.TypeSource.ORDER_INSERT)).isEqualTo(updates);
            assertThat(tracker.commitSequence()).isLessThan(updates + 1L);
            assertThat(WalConsumedCommitLog.last(root).progress()).contains(
                    new WalConsumedProgress(
                            0, WalBatchRecord.TypeSource.ORDER_INSERT, updates));
            assertThat(tracker.errorCount()).isZero();
        } finally {
            tracker.close();
        }
    }

    @Test
    void closeDrainsQueuedProgressAndDistributedUpdates() {
        Path root = tempDir.resolve("wal-close-drain");
        WalConsumedTracker tracker = new WalConsumedTracker(root, 1, 1, 16_384, List.of());
        tracker.start();
        for (int sequence = 1; sequence <= 250; sequence++) {
            tracker.commitProgress(
                    0, WalBatchRecord.TypeSource.ORDER_UPDATE, sequence);
        }
        tracker.recordOrderDistributed(0, 77L);
        tracker.recordAccountDistributed(0, 33L);
        tracker.close();

        WalConsumedCommit persisted = WalConsumedCommitLog.last(root);
        assertThat(persisted.progress()).contains(
                new WalConsumedProgress(
                        0, WalBatchRecord.TypeSource.ORDER_UPDATE, 250));
        assertThat(persisted.orderDistributed()).containsExactly(77L);
        assertThat(persisted.accountDistributed()).containsExactly(33L);

        WalConsumedTracker restarted = new WalConsumedTracker(root, 1, 1, 16_384, List.of());
        restarted.start();
        try {
            assertThat(restarted.lastConsumed(
                    0, WalBatchRecord.TypeSource.ORDER_UPDATE)).isEqualTo(250);
            assertThat(restarted.orderDistributed(0)).isEqualTo(77L);
            assertThat(restarted.accountDistributed(0)).isEqualTo(33L);
        } finally {
            restarted.close();
        }
    }

    @Test
    void stateAndSnapshotAppendDoNotWaitForDeferredForce() {
        Path root = tempDir.resolve("wal-no-force-wait");
        // 60s 才触发 force：若状态/快照写入等待 force，本测试会超时。
        WalConsumedTracker tracker = new WalConsumedTracker(
                root, 1, 0, 1_024, List.of(), 60_000L, 8_192);
        tracker.start();
        try {
            tracker.commitProgress(0, WalBatchRecord.TypeSource.ORDER_INSERT, 7L);
            awaitAll(tracker);
            assertThat(tracker.lastConsumed(
                    0, WalBatchRecord.TypeSource.ORDER_INSERT)).isEqualTo(7L);
            assertThat(tracker.commitSequence()).isGreaterThan(1L);
            WalConsumedCommit persisted = WalConsumedCommitLog.last(root);
            assertThat(persisted).isNotNull();
            assertThat(persisted.progress()).contains(
                    new WalConsumedProgress(
                            0, WalBatchRecord.TypeSource.ORDER_INSERT, 7L));
            assertThat(tracker.errorCount()).isZero();
        } finally {
            tracker.close();
        }
    }

    @Test
    void concurrentMultiproducersNeverReadUnpublishedRingSlots() throws Exception {
        Path root = tempDir.resolve("wal-concurrent-producers");
        int ringCapacity = 16;
        int perProducer = 2_000;
        WalConsumedTracker tracker = new WalConsumedTracker(
                root, 2, 0, ringCapacity, List.of());
        tracker.start();
        java.util.concurrent.ExecutorService pool =
                java.util.concurrent.Executors.newFixedThreadPool(4);
        try {
            java.util.List<java.util.concurrent.Future<?>> futures =
                    new java.util.ArrayList<>();
            for (int producer = 0; producer < 4; producer++) {
                final int slot = producer / 2;
                final WalBatchRecord.TypeSource lane = producer % 2 == 1
                        ? WalBatchRecord.TypeSource.ORDER_UPDATE
                        : WalBatchRecord.TypeSource.ORDER_INSERT;
                futures.add(pool.submit(() -> {
                    for (long sequence = 1L; sequence <= perProducer; sequence++) {
                        tracker.commitProgress(slot, lane, sequence);
                    }
                }));
            }
            for (java.util.concurrent.Future<?> future : futures) {
                future.get(15, java.util.concurrent.TimeUnit.SECONDS);
            }
            awaitAll(tracker);
            assertThat(tracker.errorCount()).isZero();
            for (int slot = 0; slot < 2; slot++) {
                assertThat(tracker.lastConsumed(
                        slot, WalBatchRecord.TypeSource.ORDER_INSERT))
                        .isEqualTo(perProducer);
                assertThat(tracker.lastConsumed(
                        slot, WalBatchRecord.TypeSource.ORDER_UPDATE))
                        .isEqualTo(perProducer);
            }
            assertThat(WalConsumedCommitLog.scan(root).tailTruncated()).isFalse();
        } finally {
            pool.shutdownNow();
            tracker.close();
        }
    }

    private static void awaitAll(WalConsumedTracker tracker) {
        assertThat(tracker.awaitProcessed(AWAIT_TIMEOUT_NANOS))
                .as("tracker drains all published events")
                .isTrue();
    }

    private static long accountSequence(WalConsumedCommit commit, int slot) {
        return commit.progress().stream()
                .filter(item -> item.slotSource() == slot
                        && item.msgType() == WalConsumedMsgType.ACCOUNT)
                .mapToLong(WalConsumedProgress::sequence)
                .findFirst()
                .orElse(0L);
    }
}
