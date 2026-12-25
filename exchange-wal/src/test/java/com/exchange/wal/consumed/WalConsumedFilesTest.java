package com.exchange.wal.consumed;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.exchange.wal.MessageWalKind;
import com.exchange.wal.WalBatchRecord;
import com.exchange.wal.WalCorruptionException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class WalConsumedFilesTest {

    @TempDir
    Path tempDir;

    @Test
    void loadsMaximumProgressPerChannelAcrossAllCheckpointFiles() throws Exception {
        Path root = tempDir.resolve("wal");
        WalConsumedCheckpoint order = new WalConsumedCheckpoint(
                MessageWalKind.ORDER, 0, 1L, 4L,
                WalBatchRecord.TypeSource.ORDER_UPDATE,
                List.of(
                        progress(0, WalBatchRecord.TypeSource.ORDER_INSERT, 3L),
                        progress(0, WalBatchRecord.TypeSource.ORDER_UPDATE, 4L),
                        progress(0, WalBatchRecord.TypeSource.ACCOUNT, 0L)));
        WalConsumedCheckpoint account = new WalConsumedCheckpoint(
                MessageWalKind.ACCOUNT, 0, 1L, 4L,
                WalBatchRecord.TypeSource.ACCOUNT,
                List.of(
                        progress(0, WalBatchRecord.TypeSource.ORDER_INSERT, 3L),
                        progress(0, WalBatchRecord.TypeSource.ORDER_UPDATE, 4L),
                        progress(0, WalBatchRecord.TypeSource.ACCOUNT, 4L)));
        Path orderPath = WalConsumedFiles.path(root, MessageWalKind.ORDER, 0, 1L, 4L);
        Path accountPath = WalConsumedFiles.path(root, MessageWalKind.ACCOUNT, 0, 1L, 4L);
        write(orderPath, order);
        write(accountPath, account);

        assertThat(WalConsumedFiles.files(root))
                .containsExactly(orderPath, accountPath);
        assertThat(WalConsumedFiles.files(root, MessageWalKind.ORDER, 0))
                .containsExactly(orderPath);
        assertThat(WalConsumedFiles.loadProgress(root)).containsExactly(
                progress(0, WalBatchRecord.TypeSource.ORDER_INSERT, 3L),
                progress(0, WalBatchRecord.TypeSource.ORDER_UPDATE, 4L),
                progress(0, WalBatchRecord.TypeSource.ACCOUNT, 4L));
    }

    @Test
    void readRejectsContentWhoseMetadataDoesNotMatchFileName() throws Exception {
        Path root = tempDir.resolve("wrong-meta");
        WalConsumedCheckpoint account = new WalConsumedCheckpoint(
                MessageWalKind.ACCOUNT, 0, 1L, 4L,
                WalBatchRecord.TypeSource.ACCOUNT,
                List.of(progress(0, WalBatchRecord.TypeSource.ACCOUNT, 4L)));
        Path orderPath = WalConsumedFiles.path(root, MessageWalKind.ORDER, 0, 1L, 4L);
        write(orderPath, account);

        assertThatThrownBy(() -> WalConsumedFiles.read(orderPath))
                .isInstanceOf(WalCorruptionException.class)
                .hasMessageContaining("does not match file name");
    }

    @Test
    void loadsIndependentAccountAppliedSnapshotsWithoutMergingIntoRawConsumed() throws Exception {
        Path root = tempDir.resolve("applied");
        WalConsumedCheckpoint slot0 = new WalConsumedCheckpoint(
                MessageWalKind.ACCOUNT, 0, 1L, 4L,
                WalBatchRecord.TypeSource.ACCOUNT,
                List.of(progress(0, WalBatchRecord.TypeSource.ACCOUNT, 4L)),
                new WalAccountAppliedSnapshot(3L,
                        List.of(new WalOrderAppliedProgress(0, 7L, 8L))));
        WalConsumedCheckpoint slot1 = new WalConsumedCheckpoint(
                MessageWalKind.ACCOUNT, 1, 1L, 4L,
                WalBatchRecord.TypeSource.ACCOUNT,
                List.of(progress(1, WalBatchRecord.TypeSource.ACCOUNT, 4L)),
                new WalAccountAppliedSnapshot(2L,
                        List.of(new WalOrderAppliedProgress(0, 11L, 5L))));
        write(WalConsumedFiles.path(root, MessageWalKind.ACCOUNT, 0, 1L, 4L), slot0);
        write(WalConsumedFiles.path(root, MessageWalKind.ACCOUNT, 1, 1L, 4L), slot1);

        WalAppliedWatermarks applied = WalConsumedFiles.loadApplied(root, 2, 2);
        assertThat(applied.accountApplied(0)).isEqualTo(3L);
        assertThat(applied.accountApplied(1)).isEqualTo(2L);
        assertThat(applied.maxOrderInsertApplied(0)).isEqualTo(11L);
        assertThat(applied.maxOrderUpdateApplied(0)).isEqualTo(8L);
        assertThat(applied.snapshot(0).orderInsertAppliedSeq(0)).isEqualTo(7L);
        assertThat(applied.snapshot(1).orderInsertAppliedSeq(0)).isEqualTo(11L);
    }

    @Test
    void fixedNameLatestSnapshotRoundTripsWithSettleAckChannelsAndOverwrites() throws Exception {
        Path root = tempDir.resolve("latest");
        List<WalConsumedProgress> first = List.of(
                progress(0, WalBatchRecord.TypeSource.ORDER_INSERT, 3L),
                new WalConsumedProgress(0, WalConsumedMsgType.ORDER_CANCEL, 7L),
                new WalConsumedProgress(0, WalConsumedMsgType.ORDER_FREEZE_ACK, 8L));
        WalConsumedFiles.writeLatestSnapshot(root, first);
        Path file = WalConsumedFiles.latestPath(root);
        assertThat(file.getFileName().toString()).isEqualTo("consumed.latest");
        assertThat(WalConsumedFiles.files(root)).isEmpty();
        assertThat(WalConsumedFiles.readLatestSnapshot(root)).containsExactlyElementsOf(first);
        assertThat(WalConsumedFiles.loadProgress(root)).containsExactlyElementsOf(first);

        List<WalConsumedProgress> second = List.of(
                progress(0, WalBatchRecord.TypeSource.ORDER_INSERT, 3L),
                new WalConsumedProgress(0, WalConsumedMsgType.ORDER_CANCEL, 11L),
                new WalConsumedProgress(0, WalConsumedMsgType.ORDER_FREEZE_ACK, 8L));
        WalConsumedFiles.writeLatestSnapshot(root, second);
        assertThat(WalConsumedFiles.readLatestSnapshot(root))
                .containsExactlyElementsOf(second);
        assertThat(WalConsumedFiles.files(root)).isEmpty();
    }

    private static WalConsumedProgress progress(
            int slot, WalBatchRecord.TypeSource msgType, long sequence) {
        return new WalConsumedProgress(slot, msgType, sequence);
    }

    private static void write(Path path, WalConsumedCheckpoint checkpoint) throws Exception {
        Files.createDirectories(path.getParent());
        Files.write(path, WalConsumedCheckpointCodec.encode(checkpoint));
    }
}
