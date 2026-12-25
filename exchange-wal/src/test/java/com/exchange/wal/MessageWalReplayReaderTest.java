package com.exchange.wal;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.List;
import java.util.zip.CRC32C;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** 备份模式增量 WAL 读取：跨文件滚动、残留尾记录重试与序列号连续性校验。 */
class MessageWalReplayReaderTest {

    @TempDir
    Path tempDir;

    @Test
    void toleratesPartialTailAndResumesAfterWriterCompletesRecord() throws Exception {
        Path root = tempDir.resolve("wal");
        Path file = MessageWalFiles.filePath(root, MessageWalKind.ORDER, 0, 1, 1_000_000);
        Files.createDirectories(file.getParent());
        byte[] payload1 = "one".getBytes(StandardCharsets.UTF_8);
        byte[] payload2 = "two-record".getBytes(StandardCharsets.UTF_8);
        byte[] record1 = recordBytes(0, 1L, payload1);
        byte[] record2 = recordBytes(0, 2L, payload2);
        int split = 12;
        try (FileChannel channel = FileChannel.open(
                file, StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE)) {
            channel.write(ByteBuffer.allocate(0));
        }
        append(file, record1);
        byte[] partial = new byte[split];
        System.arraycopy(record2, 0, partial, 0, split);
        append(file, partial);

        MessageWalReplayReader reader =
                new MessageWalReplayReader(root, MessageWalKind.ORDER, 0);
        List<WalRecord> read = new ArrayList<>();
        assertThat(reader.readAvailable(read::add)).isEqualTo(1);
        assertThat(read).extracting(WalRecord::sequence).containsExactly(1L);
        assertThat(read.get(0).payload()).isEqualTo(payload1);
        assertThat(reader.lastSequence()).isEqualTo(1L);
        assertThat(reader.readAvailable(r -> {
            throw new AssertionError("no new complete record expected");
        })).isZero();

        byte[] remainder = new byte[record2.length - split];
        System.arraycopy(record2, split, remainder, 0, remainder.length);
        append(file, remainder);
        read.clear();
        assertThat(reader.readAvailable(read::add)).isEqualTo(1);
        assertThat(read).extracting(WalRecord::sequence).containsExactly(2L);
        assertThat(read.get(0).payload()).isEqualTo(payload2);
        assertThat(reader.lastSequence()).isEqualTo(2L);
    }

    @Test
    void readsAcrossRolledFilesAndContinuesIncrementally() throws Exception {
        Path root = tempDir.resolve("wal");
        Path walRoot = root;
        byte[] p1 = "a".getBytes(StandardCharsets.UTF_8);
        byte[] p2 = "b".getBytes(StandardCharsets.UTF_8);
        byte[] p3 = "c".getBytes(StandardCharsets.UTF_8);
        byte[] p4 = "d".getBytes(StandardCharsets.UTF_8);
        MessageWalWriter writer = new MessageWalWriter(walRoot, MessageWalKind.ACCOUNT, 1, 2);
        try {
            writer.append(1L, p1);
            writer.append(2L, p2);
            writer.commit();
            MessageWalReplayReader reader =
                    new MessageWalReplayReader(walRoot, MessageWalKind.ACCOUNT, 1);
            List<WalRecord> read = new ArrayList<>();
            assertThat(reader.readAvailable(read::add)).isEqualTo(2);
            assertThat(read).extracting(WalRecord::sequence).containsExactly(1L, 2L);

            writer.append(3L, p3);
            writer.commit();
            assertThat(MessageWalFiles.files(walRoot, MessageWalKind.ACCOUNT, 1)).hasSize(2);
            read.clear();
            assertThat(reader.readAvailable(read::add)).isEqualTo(1);
            assertThat(read).extracting(WalRecord::sequence).containsExactly(3L);
            assertThat(read.get(0).payload()).isEqualTo(p3);

            writer.append(4L, p4);
            writer.commit();
            read.clear();
            assertThat(reader.readAvailable(read::add)).isEqualTo(1);
            assertThat(read).extracting(WalRecord::sequence).containsExactly(4L);
            assertThat(read.get(0).payload()).isEqualTo(p4);
            assertThat(reader.readAvailable(r -> {
                throw new AssertionError("no new record expected");
            })).isZero();
        } finally {
            writer.close();
        }
    }

    @Test
    void rejectsSequenceGap() throws Exception {
        Path root = tempDir.resolve("wal");
        Path file = MessageWalFiles.filePath(root, MessageWalKind.ORDER, 1, 1, 2);
        Files.createDirectories(file.getParent());
        append(file, recordBytes(1, 1L, "x".getBytes(StandardCharsets.UTF_8)));
        append(file, recordBytes(1, 3L, "y".getBytes(StandardCharsets.UTF_8)));
        MessageWalReplayReader reader =
                new MessageWalReplayReader(root, MessageWalKind.ORDER, 1);
        assertThatThrownBy(() -> reader.readAvailable(record -> { }))
                .isInstanceOf(WalCorruptionException.class)
                .hasMessageContaining("sequence gap");
    }

    @Test
    void readsBatchRecordsIncrementallyWithMetadataAcrossRolledFiles() {
        Path root = tempDir.resolve("wal-batches-replay");
        try (MessageWalWriter writer =
                new MessageWalWriter(root, MessageWalKind.ORDER, 0, 2)) {
            byte[] p1 = "p1".getBytes(StandardCharsets.UTF_8);
            byte[] p2 = "p2".getBytes(StandardCharsets.UTF_8);
            byte[] p3 = "p3".getBytes(StandardCharsets.UTF_8);
            byte[] p4 = "p4".getBytes(StandardCharsets.UTF_8);
            byte[] p5 = "p5".getBytes(StandardCharsets.UTF_8);
            byte[] p6 = "p6".getBytes(StandardCharsets.UTF_8);
            writer.appendBatch(1L, WalBatchRecord.TypeSource.ORDER_INSERT,
                    List.of(p1, p2, p3));
            writer.appendBatch(2L, WalBatchRecord.TypeSource.ORDER_UPDATE,
                    List.of(p4, p5, p6));
            writer.commit();

            MessageWalReplayReader reader =
                    new MessageWalReplayReader(root, MessageWalKind.ORDER, 0);
            List<WalBatchRecord> batches = new ArrayList<>();
            assertThat(reader.readAvailableBatches(batches::add)).isEqualTo(2);
            assertThat(batches).hasSize(2);
            assertThat(batches.get(0).sequence()).isEqualTo(1L);
            assertThat(batches.get(0).recordCount()).isEqualTo(3);
            assertThat(batches.get(0).slotSource()).isZero();
            assertThat(batches.get(0).typeSource())
                    .isEqualTo(WalBatchRecord.TypeSource.ORDER_INSERT);
            assertThat(batches.get(1).sequence()).isEqualTo(2L);
            assertThat(batches.get(1).recordCount()).isEqualTo(3);
            assertThat(batches.get(1).typeSource())
                    .isEqualTo(WalBatchRecord.TypeSource.ORDER_UPDATE);
            assertThat(reader.lastSequence()).isEqualTo(2L);
            assertThat(reader.expectedSequence()).isEqualTo(3L);
            assertThat(MessageWalFiles.files(root, MessageWalKind.ORDER, 0)).hasSize(1);

            byte[] p7 = "p7".getBytes(StandardCharsets.UTF_8);
            byte[] p8 = "p8".getBytes(StandardCharsets.UTF_8);
            writer.appendBatch(3L, WalBatchRecord.TypeSource.ORDER_INSERT, List.of(p7, p8));
            writer.commit();
            batches.clear();
            assertThat(reader.readAvailableBatches(batches::add)).isEqualTo(1);
            assertThat(batches).hasSize(1);
            assertThat(batches.get(0).sequence()).isEqualTo(3L);
            assertThat(batches.get(0).recordCount()).isEqualTo(2);
            assertThat(reader.lastSequence()).isEqualTo(3L);
            assertThat(reader.expectedSequence()).isEqualTo(4L);
            assertThat(MessageWalFiles.files(root, MessageWalKind.ORDER, 0)).hasSize(2);
        }
    }

    private static byte[] recordBytes(int slot, long sequence, byte[] payload) {
        ByteBuffer header = ByteBuffer.allocate(WalFormat.HEADER_LENGTH)
                .order(ByteOrder.LITTLE_ENDIAN);
        header.putInt(WalFormat.MAGIC)
                .putShort(WalFormat.FORMAT_VERSION)
                .putInt(slot)
                .putLong(sequence)
                .putShort(MessageWalWriter.EVENT_MESSAGE)
                .putInt(payload.length);
        byte[] headerBytes = header.array();
        CRC32C crc = new CRC32C();
        crc.update(headerBytes, 0, headerBytes.length);
        crc.update(payload, 0, payload.length);
        ByteBuffer record = ByteBuffer.allocate(
                        WalFormat.RECORD_OVERHEAD + payload.length)
                .order(ByteOrder.LITTLE_ENDIAN);
        record.put(headerBytes).put(payload).putInt((int) crc.getValue());
        return record.array();
    }

    private static void append(Path file, byte[] bytes) throws IOException {
        try (FileChannel channel = FileChannel.open(
                file, StandardOpenOption.CREATE, StandardOpenOption.WRITE,
                StandardOpenOption.APPEND)) {
            ByteBuffer buffer = ByteBuffer.wrap(bytes);
            while (buffer.hasRemaining()) {
                channel.write(buffer);
            }
            channel.force(false);
        }
    }
}
