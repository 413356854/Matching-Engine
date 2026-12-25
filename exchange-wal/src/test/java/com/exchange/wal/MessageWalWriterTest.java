package com.exchange.wal;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** 队列消息 WAL：批次序列号、文件命名、每 1000 个批次记录滚动、重启续写与读取校验。 */
class MessageWalWriterTest {

    @TempDir
    Path tempDir;

    @Test
    void defaultFileNameMatchesRequiredLayout() {
        Path orderFile = MessageWalFiles.filePath(
                tempDir, MessageWalKind.ORDER, 0, 1, 1_000);
        assertThat(orderFile.getFileName().toString()).isEqualTo("order-0-wal-1-1000.bin");
        assertThat(orderFile.getParent().getFileName().toString()).isEqualTo("0");
        assertThat(orderFile.getParent().getParent().getFileName().toString()).isEqualTo("order");
        Path accountFile = MessageWalFiles.filePath(
                tempDir, MessageWalKind.ACCOUNT, 3, 1, 1_000);
        assertThat(accountFile.getFileName().toString())
                .isEqualTo("account-3-wal-1-1000.bin");
        assertThat(accountFile.getParent().getParent().getFileName().toString())
                .isEqualTo("account");
        assertThat(MessageWalFiles.DEFAULT_BATCH_RECORDS_PER_FILE).isEqualTo(1_000L);
        assertThat(MessageWalFiles.DEFAULT_MESSAGES_PER_FILE).isEqualTo(1_000L);
        try (MessageWalWriter writer =
                new MessageWalWriter(tempDir.resolve("default-writer"), MessageWalKind.ORDER, 0)) {
            assertThat(writer.batchRecordsPerFile()).isEqualTo(1_000);
            assertThat(writer.currentFile().getFileName().toString())
                    .isEqualTo("order-0-wal-1-1000.bin");
        }
    }

    @Test
    void writesRolledFilesAndRejectsNonContiguousSequences() {
        Path root = tempDir.resolve("wal");
        byte[] one = "one".getBytes(StandardCharsets.UTF_8);
        byte[] two = "two".getBytes(StandardCharsets.UTF_8);
        byte[] three = "three".getBytes(StandardCharsets.UTF_8);

        try (MessageWalWriter writer =
                new MessageWalWriter(root, MessageWalKind.ACCOUNT, 1, 2)) {
            writer.append(1L, one);
            writer.append(2L, two);
            assertThatThrownBy(() -> writer.append(4L, three))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("non-contiguous");
            assertThatThrownBy(() -> writer.append(2L, three))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("non-contiguous");
            writer.append(3L, three);
            assertThat(writer.currentFile().getFileName().toString())
                    .isEqualTo("account-1-wal-3-4.bin");
            assertThat(writer.lastSequence()).isEqualTo(3L);
            assertThat(writer.recordsInFile()).isEqualTo(1L);
        }

        List<MessageWalFiles.FileRange> files =
                MessageWalFiles.files(root, MessageWalKind.ACCOUNT, 1);
        assertThat(files).hasSize(2);
        assertThat(files.get(0).path().getFileName().toString())
                .isEqualTo("account-1-wal-1-2.bin");
        assertThat(files.get(1).path().getFileName().toString())
                .isEqualTo("account-1-wal-3-4.bin");

        WalReadResult result = new MessageWalReader(
                root, MessageWalKind.ACCOUNT, 1).readAll();
        assertThat(result.batches()).hasSize(3);
        assertThat(result.records()).hasSize(3);
        assertThat(result.records()).extracting(WalRecord::sequence)
                .containsExactly(1L, 2L, 3L);
        assertThat(result.records().get(2).payload()).isEqualTo(three);

        // 重启后续写：从最后一个批次 sequence+1 继续
        try (MessageWalWriter writer =
                new MessageWalWriter(root, MessageWalKind.ACCOUNT, 1, 2)) {
            assertThat(writer.lastSequence()).isEqualTo(3L);
            assertThat(writer.currentFile().getFileName().toString())
                    .isEqualTo("account-1-wal-3-4.bin");
            writer.append(4L, "four".getBytes(StandardCharsets.UTF_8));
            writer.append(5L, "five".getBytes(StandardCharsets.UTF_8));
            assertThat(writer.currentFile().getFileName().toString())
                    .isEqualTo("account-1-wal-5-6.bin");
        }

        WalReadResult afterRestart = new MessageWalReader(
                root, MessageWalKind.ACCOUNT, 1).readAll();
        assertThat(afterRestart.records()).extracting(WalRecord::sequence)
                .containsExactly(1L, 2L, 3L, 4L, 5L);
        assertThat(MessageWalFiles.files(root, MessageWalKind.ACCOUNT, 1)).hasSize(3);
    }

    @Test
    void writesBatchFramesWithSingleBatchSequenceAndRollsByBatchRecordCount()
            throws Exception {
        Path root = tempDir.resolve("wal-batches");
        WalBatchRecord first = WalBatchRecord.of(1L, 1, WalBatchRecord.TypeSource.ACCOUNT,
                List.of(payload("a"), payload("b"), payload("c")));
        WalBatchRecord second = WalBatchRecord.of(2L, 1, WalBatchRecord.TypeSource.ACCOUNT,
                List.of(payload("d"), payload("e")));
        WalBatchRecord third = WalBatchRecord.of(3L, 1, WalBatchRecord.TypeSource.ACCOUNT,
                List.of(payload("f"), payload("g"), payload("h")));

        try (MessageWalWriter writer =
                new MessageWalWriter(root, MessageWalKind.ACCOUNT, 1, 2)) {
            writer.appendBatch(first);
            writer.appendBatch(second);
            assertThat(writer.currentFile().getFileName().toString())
                    .isEqualTo("account-1-wal-1-2.bin");
            // 2 个批次记录已写满当前文件（5 条业务消息仍只占 2 个批次序列号），
            // 第 3 个批次记录滚动到下一个文件。
            writer.appendBatch(third);
            assertThat(writer.currentFile().getFileName().toString())
                    .isEqualTo("account-1-wal-3-4.bin");
            assertThat(writer.lastSequence()).isEqualTo(3L);
            assertThat(writer.recordsInFile()).isEqualTo(1L);
            // 滚动前已 commit 前两个批次；当前待提交的是滚动后写入的第 3 个批次（3 条消息）。
            assertThat(writer.pendingRecords()).isEqualTo(3L);
            assertThat(writer.pendingBatches()).isEqualTo(1L);
        }

        List<MessageWalFiles.FileRange> files =
                MessageWalFiles.files(root, MessageWalKind.ACCOUNT, 1);
        assertThat(files).extracting(MessageWalFiles.FileRange::from)
                .containsExactly(1L, 3L);
        assertThat(files).extracting(MessageWalFiles.FileRange::to)
                .containsExactly(2L, 4L);
        // 文件首帧必须是新的 EVENT_BATCH 帧，payload 以 MWBR 批次记录头开始，
        // 而不是旧代码逐条写入的 EVENT_MESSAGE 单行记录。
        byte[] firstFrame = Files.readAllBytes(files.get(0).path());
        assertThat((short) ((firstFrame[WalFormat.HEADER_LENGTH - 6] & 0xFF)
                | ((firstFrame[WalFormat.HEADER_LENGTH - 5] & 0xFF) << 8)))
                .isEqualTo(MessageWalWriter.EVENT_BATCH);
        assertThat(java.util.Arrays.copyOfRange(
                firstFrame, WalFormat.HEADER_LENGTH, WalFormat.HEADER_LENGTH + 4))
                .containsExactly('M', 'W', 'B', 'R');

        WalReadResult result = new MessageWalReader(
                root, MessageWalKind.ACCOUNT, 1).readAll();
        assertThat(result.batches()).hasSize(3);
        assertThat(result.batches()).extracting(WalBatchRecord::sequence)
                .containsExactly(1L, 2L, 3L);
        assertThat(result.batches()).extracting(WalBatchRecord::recordCount)
                .containsExactly(3, 2, 3);
        assertThat(result.batches()).allSatisfy(batch -> {
            assertThat(batch.slotSource()).isEqualTo(1);
            assertThat(batch.typeSource()).isEqualTo(WalBatchRecord.TypeSource.ACCOUNT);
        });
        // 批内 3 条消息共享批次 sequence=1，不再各自分配序列号。
        assertThat(result.records()).extracting(WalRecord::sequence)
                .containsExactly(1L, 1L, 1L, 2L, 2L, 3L, 3L, 3L);
        assertThat(result.records()).extracting(WalRecord::payload)
                .containsExactly(
                        payload("a"), payload("b"), payload("c"), payload("d"),
                        payload("e"), payload("f"), payload("g"), payload("h"));
        assertThat(result.lastSequence()).isEqualTo(3L);
    }

    @Test
    void defaultFileHoldsOneThousandBatchRecords() {
        Path root = tempDir.resolve("wal-thousand-batches");
        try (MessageWalWriter writer =
                new MessageWalWriter(root, MessageWalKind.ORDER, 0)) {
            for (long sequence = 1L; sequence <= 1_000L; sequence++) {
                writer.appendBatch(sequence, WalBatchRecord.TypeSource.ORDER_INSERT,
                        List.of(payload("batch-" + sequence)));
            }
            assertThat(writer.currentFile().getFileName().toString())
                    .isEqualTo("order-0-wal-1-1000.bin");
            assertThat(writer.recordsInFile()).isEqualTo(1_000L);
            writer.appendBatch(1_001L, WalBatchRecord.TypeSource.ORDER_INSERT,
                    List.of(payload("batch-1001")));
            assertThat(writer.currentFile().getFileName().toString())
                    .isEqualTo("order-0-wal-1001-2000.bin");
            assertThat(writer.recordsInFile()).isEqualTo(1L);
            assertThat(writer.lastSequence()).isEqualTo(1_001L);
        }
        assertThat(MessageWalFiles.files(root, MessageWalKind.ORDER, 0))
                .extracting(MessageWalFiles.FileRange::from)
                .containsExactly(1L, 1_001L);
        WalReadResult result = new MessageWalReader(
                root, MessageWalKind.ORDER, 0).readAll();
        assertThat(result.batches()).hasSize(1_001);
        assertThat(result.batches().get(999).sequence()).isEqualTo(1_000L);
        assertThat(result.batches().get(1_000).sequence()).isEqualTo(1_001L);
        assertThat(result.records()).hasSize(1_001);
    }

    @Test
    void oneBatchPerFileCountsBatchRecordsNotContainedMessages() {
        Path root = tempDir.resolve("wal-one-batch-per-file");
        try (MessageWalWriter writer =
                new MessageWalWriter(root, MessageWalKind.ACCOUNT, 0, 1)) {
            writer.appendBatch(1L, WalBatchRecord.TypeSource.ACCOUNT,
                    List.of(payload("a"), payload("b"), payload("c")));
            assertThat(writer.currentFile().getFileName().toString())
                    .isEqualTo("account-0-wal-1-1.bin");
            writer.appendBatch(2L, WalBatchRecord.TypeSource.ACCOUNT,
                    List.of(payload("d"), payload("e")));
            assertThat(writer.currentFile().getFileName().toString())
                    .isEqualTo("account-0-wal-2-2.bin");
            assertThat(writer.lastSequence()).isEqualTo(2L);
        }
        WalReadResult result = new MessageWalReader(
                root, MessageWalKind.ACCOUNT, 0).readAll();
        assertThat(result.batches()).hasSize(2);
        assertThat(result.batches()).extracting(WalBatchRecord::sequence)
                .containsExactly(1L, 2L);
        assertThat(result.batches()).extracting(WalBatchRecord::recordCount)
                .containsExactly(3, 2);
        assertThat(result.records()).extracting(WalRecord::sequence)
                .containsExactly(1L, 1L, 1L, 2L, 2L);
    }

    @Test
    void restartsFromEmptyLatestRolledFileUsingItsFromRange() {
        Path root = tempDir.resolve("wal-empty-restart");
        try (MessageWalWriter writer =
                new MessageWalWriter(root, MessageWalKind.ACCOUNT, 0, 2)) {
            writer.appendBatch(1L, WalBatchRecord.TypeSource.ACCOUNT,
                    List.of(payload("a"), payload("b")));
            writer.appendBatch(2L, WalBatchRecord.TypeSource.ACCOUNT,
                    List.of(payload("c"), payload("d")));
        }
        // 重新打开已满（2 个批次记录）文件：滚动并留下一个 from=3 的最新空文件，不写任何记录就关闭。
        try (MessageWalWriter ignored =
                new MessageWalWriter(root, MessageWalKind.ACCOUNT, 0, 2)) {
            assertThat(ignored.currentFile().getFileName().toString())
                    .isEqualTo("account-0-wal-3-4.bin");
        }
        try (MessageWalWriter writer =
                new MessageWalWriter(root, MessageWalKind.ACCOUNT, 0, 2)) {
            assertThat(writer.lastSequence()).isEqualTo(2L);
            assertThat(writer.currentFile().getFileName().toString())
                    .isEqualTo("account-0-wal-3-4.bin");
            writer.appendBatch(3L, WalBatchRecord.TypeSource.ACCOUNT,
                    List.of(payload("e"), payload("f")));
        }
        WalReadResult result = new MessageWalReader(
                root, MessageWalKind.ACCOUNT, 0).readAll();
        assertThat(result.batches()).hasSize(3);
        assertThat(result.batches()).extracting(WalBatchRecord::sequence)
                .containsExactly(1L, 2L, 3L);
        assertThat(result.records()).extracting(WalRecord::sequence)
                .containsExactly(1L, 1L, 2L, 2L, 3L, 3L);
    }

    private static byte[] payload(String text) {
        return text.getBytes(StandardCharsets.UTF_8);
    }
}
