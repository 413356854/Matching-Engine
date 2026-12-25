package com.exchange.wal;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.io.ByteArrayOutputStream;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.List;
import java.util.zip.CRC32C;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** 最新 WAL 文件的严格连续性、重复内容校验、断号备份与截断。 */
class MessageWalStartupRecoveryTest {

    private static final MessageWalKind KIND = MessageWalKind.ORDER;
    private static final WalBatchRecord.TypeSource INSERT =
            WalBatchRecord.TypeSource.ORDER_INSERT;
    private static final WalBatchRecord.TypeSource UPDATE =
            WalBatchRecord.TypeSource.ORDER_UPDATE;

    @TempDir
    Path tempDir;

    @Test
    void defaultsToZeroWhenNoWalFileExists() {
        Path root = tempDir.resolve("wal-empty");

        MessageWalStartupRecovery.Result result =
                MessageWalStartupRecovery.recoverLastFile(root, KIND, 0);

        assertThat(result.file()).isNull();
        assertThat(result.batches()).isEmpty();
        assertThat(result.lastSequence()).isZero();
        assertThat(result.truncated()).isFalse();
        assertThat(result.backupFile()).isNull();
        assertThat(result.repairedGap()).isFalse();
        assertThat(result.duplicateBatches()).isZero();

        try (MessageWalWriter writer = new MessageWalWriter(root, KIND, 0, 10)) {
            assertThat(writer.lastSequence()).isZero();
            assertThat(writer.startupRecovery().file()).isNull();
        }
    }

    @Test
    void backsUpOriginalThenTruncatesGapRecordAndEverythingAfterIt() throws Exception {
        Path root = tempDir.resolve("wal-gap");
        Path file = MessageWalFiles.filePath(root, KIND, 0, 1, 10);
        WalBatchRecord one = batch(1L, INSERT, "one");
        WalBatchRecord two = batch(2L, UPDATE, "two");
        byte[] original = frames(
                one, two,
                batch(4L, INSERT, "four"),
                batch(5L, UPDATE, "five"));
        writeRaw(file, original);

        MessageWalStartupRecovery.Result result =
                MessageWalStartupRecovery.recoverLastFile(root, KIND, 0);

        assertThat(result.file()).isEqualTo(file);
        assertThat(result.repairedGap()).isTrue();
        assertThat(result.truncated()).isTrue();
        assertThat(result.batches()).extracting(WalBatchRecord::sequence)
                .containsExactly(1L, 2L);
        assertThat(result.lastSequence()).isEqualTo(2L);
        Path backup = MessageWalStartupRecovery.backupPath(file);
        assertThat(result.backupFile()).isEqualTo(backup);
        assertThat(Files.readAllBytes(backup)).containsExactly(original);
        assertThat(Files.readAllBytes(file))
                .containsExactly(frames(one, two));
        assertThat(new MessageWalReader(root, KIND, 0)
                .readFile(file).batches()).extracting(WalBatchRecord::sequence)
                .containsExactly(1L, 2L);

        // 修正后的有效尾部成为下一次续写和主序列号（主计数器）的起点。
        try (MessageWalWriter writer = new MessageWalWriter(root, KIND, 0, 10)) {
            assertThat(writer.lastSequence()).isEqualTo(2L);
            assertThat(writer.recordsInFile()).isEqualTo(2L);
            writer.appendBatch(batch(3L, INSERT, "three"));
            assertThat(writer.lastSequence()).isEqualTo(3L);
        }
        assertThat(new MessageWalReader(root, KIND, 0).readAll().batches())
                .extracting(WalBatchRecord::sequence)
                .containsExactly(1L, 2L, 3L);
    }

    @Test
    void identicalDuplicateIsIgnoredWithoutChangingTheFileOrSequence() throws Exception {
        Path root = tempDir.resolve("wal-duplicate");
        Path file = MessageWalFiles.filePath(root, KIND, 0, 1, 10);
        WalBatchRecord duplicate = batch(2L, UPDATE, "same");
        byte[] original = frames(
                batch(1L, INSERT, "one"),
                duplicate,
                batch(2L, UPDATE, "same"),
                batch(3L, INSERT, "three"));
        writeRaw(file, original);

        MessageWalStartupRecovery.Result result =
                MessageWalStartupRecovery.recoverLastFile(root, KIND, 0);

        assertThat(result.batches()).extracting(WalBatchRecord::sequence)
                .containsExactly(1L, 2L, 3L);
        assertThat(result.lastSequence()).isEqualTo(3L);
        assertThat(result.duplicateBatches()).isEqualTo(1L);
        assertThat(result.repairedGap()).isFalse();
        assertThat(result.truncated()).isFalse();
        assertThat(result.backupFile()).isNull();
        assertThat(Files.readAllBytes(file)).containsExactly(original);
        assertThat(Files.exists(MessageWalStartupRecovery.backupPath(file))).isFalse();

        try (MessageWalWriter writer = new MessageWalWriter(root, KIND, 0, 10)) {
            assertThat(writer.lastSequence()).isEqualTo(3L);
            // 重复帧不占逻辑批次容量，不能在未满文件时提前滚动。
            assertThat(writer.recordsInFile()).isEqualTo(3L);
            assertThat(writer.startupRecovery().duplicateBatches()).isEqualTo(1L);
            writer.appendBatch(batch(4L, UPDATE, "four"));
            assertThat(writer.currentFile()).isEqualTo(file);
            assertThat(writer.lastSequence()).isEqualTo(4L);
        }
        assertThat(new MessageWalReader(root, KIND, 0).readFile(file).batches())
                .extracting(WalBatchRecord::sequence)
                .containsExactly(1L, 2L, 2L, 3L, 4L);
    }

    @Test
    void gapAtFirstRecordCorrectsToEmptyFileAndKeepsRangeFromAsNextSequence()
            throws Exception {
        Path root = tempDir.resolve("wal-gap-at-start");
        Path file = MessageWalFiles.filePath(root, KIND, 0, 5, 8);
        byte[] original = frames(
                batch(6L, UPDATE, "six"),
                batch(7L, UPDATE, "seven"));
        writeRaw(file, original);

        MessageWalStartupRecovery.Result result =
                MessageWalStartupRecovery.recoverLastFile(root, KIND, 0);

        assertThat(result.file()).isEqualTo(file);
        assertThat(result.batches()).isEmpty();
        assertThat(result.lastSequence()).isEqualTo(4L);
        assertThat(result.repairedGap()).isTrue();
        assertThat(Files.size(file)).isZero();
        assertThat(Files.readAllBytes(result.backupFile())).containsExactly(original);

        try (MessageWalWriter writer = new MessageWalWriter(root, KIND, 0, 4)) {
            assertThat(writer.lastSequence()).isEqualTo(4L);
            assertThat(writer.currentFile()).isEqualTo(file);
            writer.appendBatch(batch(5L, INSERT, "five"));
            assertThat(writer.lastSequence()).isEqualTo(5L);
        }
        assertThat(new MessageWalReader(root, KIND, 0).readFile(file).batches())
                .extracting(WalBatchRecord::sequence)
                .containsExactly(5L);
    }

    @Test
    void duplicateWithDifferentContentFailsStartupAndLeavesFileUntouched() throws Exception {
        Path root = tempDir.resolve("wal-duplicate-mismatch");
        Path file = MessageWalFiles.filePath(root, KIND, 0, 1, 10);
        byte[] original = frames(
                batch(1L, INSERT, "one"),
                batch(2L, UPDATE, "first"),
                batch(2L, UPDATE, "different"),
                batch(3L, INSERT, "three"));
        writeRaw(file, original);

        assertThatThrownBy(() -> MessageWalStartupRecovery.recoverLastFile(root, KIND, 0))
                .isInstanceOf(WalCorruptionException.class)
                .hasMessageContaining("duplicate sequence content mismatch");
        assertThat(Files.readAllBytes(file)).containsExactly(original);
        assertThat(Files.exists(MessageWalStartupRecovery.backupPath(file))).isFalse();
        assertThatThrownBy(() -> new MessageWalWriter(root, KIND, 0, 10))
                .isInstanceOf(WalCorruptionException.class)
                .hasMessageContaining("duplicate sequence content mismatch");
        assertThat(Files.readAllBytes(file)).containsExactly(original);
    }

    @Test
    void duplicateBeforeTheFileRangeIsComparedWithThePreviousWal() throws Exception {
        Path root = tempDir.resolve("wal-duplicate-previous-file");
        Path first = MessageWalFiles.filePath(root, KIND, 0, 1, 2);
        Path last = MessageWalFiles.filePath(root, KIND, 0, 3, 4);
        writeRaw(first, frames(
                batch(1L, INSERT, "one"),
                batch(2L, UPDATE, "same")));
        writeRaw(last, frames(
                batch(2L, UPDATE, "same"),
                batch(3L, INSERT, "three"),
                batch(4L, UPDATE, "four")));

        MessageWalStartupRecovery.Result result =
                MessageWalStartupRecovery.recoverLastFile(root, KIND, 0);

        assertThat(result.batches()).extracting(WalBatchRecord::sequence)
                .containsExactly(3L, 4L);
        assertThat(result.lastSequence()).isEqualTo(4L);
        assertThat(result.duplicateBatches()).isEqualTo(1L);
        assertThat(result.repairedGap()).isFalse();
    }

    @Test
    void tornTailIsTruncatedWithoutGapBackup() throws Exception {
        Path root = tempDir.resolve("wal-torn-tail");
        Path file = MessageWalFiles.filePath(root, KIND, 0, 1, 10);
        WalBatchRecord one = batch(1L, INSERT, "one");
        WalBatchRecord two = batch(2L, UPDATE, "two");
        byte[] valid = frames(one, two);
        byte[] partialNext = Arrays.copyOf(
                frames(batch(3L, INSERT, "three")), 11);
        writeRaw(file, concat(valid, partialNext));

        MessageWalStartupRecovery.Result result =
                MessageWalStartupRecovery.recoverLastFile(root, KIND, 0);

        assertThat(result.batches()).extracting(WalBatchRecord::sequence)
                .containsExactly(1L, 2L);
        assertThat(result.lastSequence()).isEqualTo(2L);
        assertThat(result.truncated()).isTrue();
        assertThat(result.repairedGap()).isFalse();
        assertThat(result.backupFile()).isNull();
        assertThat(Files.readAllBytes(file)).containsExactly(valid);
    }

    private static WalBatchRecord batch(
            long sequence, WalBatchRecord.TypeSource type, String text) {
        return WalBatchRecord.of(
                sequence, 0, type,
                List.of(text.getBytes(StandardCharsets.UTF_8)));
    }

    private static byte[] frames(WalBatchRecord... batches) {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        for (WalBatchRecord batch : batches) {
            out.writeBytes(frame(batch));
        }
        return out.toByteArray();
    }

    private static byte[] frame(WalBatchRecord batch) {
        byte[] payload = MessageWalBatchCodec.encode(batch);
        byte[] header = ByteBuffer.allocate(WalFormat.HEADER_LENGTH)
                .order(ByteOrder.LITTLE_ENDIAN)
                .putInt(WalFormat.MAGIC)
                .putShort(WalFormat.FORMAT_VERSION)
                .putInt(batch.slotSource())
                .putLong(batch.sequence())
                .putShort(MessageWalWriter.EVENT_BATCH)
                .putInt(payload.length)
                .array();
        CRC32C crc = new CRC32C();
        crc.update(header, 0, header.length);
        crc.update(payload, 0, payload.length);
        return ByteBuffer.allocate(WalFormat.RECORD_OVERHEAD + payload.length)
                .order(ByteOrder.LITTLE_ENDIAN)
                .put(header)
                .put(payload)
                .putInt((int) crc.getValue())
                .array();
    }

    private static byte[] concat(byte[] left, byte[] right) {
        byte[] result = Arrays.copyOf(left, left.length + right.length);
        System.arraycopy(right, 0, result, left.length, right.length);
        return result;
    }

    private static void writeRaw(Path file, byte[] bytes) throws Exception {
        Files.createDirectories(file.getParent());
        Files.write(file, bytes);
    }
}
