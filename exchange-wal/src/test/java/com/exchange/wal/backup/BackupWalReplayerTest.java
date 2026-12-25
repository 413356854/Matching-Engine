package com.exchange.wal.backup;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.exchange.common.backup.BackupModule;
import com.exchange.common.backup.BackupRecord;
import com.exchange.common.backup.InMemoryBackupAdminPort;
import com.exchange.wal.MessageWalFiles;
import com.exchange.wal.MessageWalKind;
import com.exchange.wal.MessageWalWriter;
import com.exchange.wal.WalCorruptionException;
import com.exchange.wal.WalBatchRecord;
import com.exchange.wal.WalFormat;
import com.exchange.wal.WalRecord;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.List;
import java.util.zip.CRC32C;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** 备份核心：内存记录明文 JSON 备份文件 + admin 备份路径记录、只加载非最新文件、序列号校验。 */
class BackupWalReplayerTest {

    private static final BackupModule MODULE = BackupModule.ORDER;
    private static final MessageWalKind KIND = MessageWalKind.ORDER;
    private static final int SLOT = 0;

    @TempDir
    Path tempDir;

    @Test
    void loadsOnlyNonLatestFileWritesJsonBackupAndSavesBackupPath() throws Exception {
        Path root = tempDir.resolve("wal");
        Path file0 = writeRawFile(root, 1, 1000, List.of(
                new Raw(1, "p1"), new Raw(2, "p2")));
        createEmptyLatestFile(root, 1001, 2000);
        InMemoryBackupAdminPort admin = new InMemoryBackupAdminPort();
        StateCodec codec = new StateCodec();
        BackupWalReplayer worker = worker(root, admin, codec);

        assertThat(worker.loadCompleteFiles()).isEqualTo(2L);
        assertThat(codec.state.toString()).isEqualTo("1:p1;2:p2;");
        assertThat(worker.lastSequence()).isEqualTo(2L);
        assertThat(worker.appliedRecords()).isEqualTo(2L);
        assertThat(worker.savedRecords()).isEqualTo(1L);
        assertThat(worker.duplicateRecords()).isZero();
        assertThat(worker.nextFileIndex()).isEqualTo(1);

        // 最新空文件不会被加载；再次调用不重复执行
        assertThat(worker.loadCompleteFiles()).isZero();
        assertThat(codec.state.toString()).isEqualTo("1:p1;2:p2;");

        BackupRecord latest = admin.findLatest(MODULE, SLOT).orElseThrow();
        assertThat(latest.walSequence()).isEqualTo(2L);
        assertThat(latest.walFile()).isEqualTo(file0.getFileName().toString());
        assertThat(latest.walFileIndex()).isZero();
        Path backupFile = Path.of(latest.backupPath());
        assertThat(Files.exists(backupFile)).isTrue();
        assertThat(backupFile.getFileName().toString()).endsWith(".json");
        String json = Files.readString(backupFile, StandardCharsets.UTF_8);
        // 明文 JSON：直接包含记录集内容，不做 encode
        assertThat(json)
                .contains("\"module\":\"ORDER\"")
                .contains("\"walSequence\":2")
                .contains("\"state\":\"1:p1;2:p2;\"")
                .contains("p1")
                .contains("p2");
        assertThat(admin.listRecords(MODULE, SLOT, 0L, null, 10))
                .extracting(BackupRecord::walSequence)
                .containsExactly(2L);
    }

    @Test
    void restoresMemoryFromBackupJsonAndContinuesFromBackupPosition() throws Exception {
        Path root = tempDir.resolve("wal");
        writeRawFile(root, 1, 2, List.of(new Raw(1, "p1"), new Raw(2, "p2")));
        createEmptyLatestFile(root, 3, 4);
        InMemoryBackupAdminPort admin = new InMemoryBackupAdminPort();
        StateCodec firstCodec = new StateCodec();
        BackupWalReplayer first = worker(root, admin, firstCodec);
        assertThat(first.loadCompleteFiles()).isEqualTo(2L);

        // 备份之后 WAL 继续滚动：文件1写入 seq3/seq4，文件2为最新空文件
        writeRawFile(root, 3, 4, List.of(new Raw(3, "p3"), new Raw(4, "p4")));
        createEmptyLatestFile(root, 5, 6);

        StateCodec secondCodec = new StateCodec();
        BackupWalReplayer second = worker(root, admin, secondCodec);
        // 从备份 JSON 恢复历史内存记录
        second.restoreIfNeeded();
        assertThat(second.restoredRecords()).isEqualTo(2L);
        assertThat(second.lastSequence()).isEqualTo(2L);
        assertThat(secondCodec.state.toString()).isEqualTo("1:p1;2:p2;");

        // 从备份位点之后继续加载文件1执行并写新备份 JSON
        assertThat(second.loadCompleteFiles()).isEqualTo(2L);
        assertThat(second.appliedRecords()).isEqualTo(2L);
        assertThat(second.savedRecords()).isEqualTo(1L);
        assertThat(second.duplicateRecords()).isZero();
        assertThat(second.lastSequence()).isEqualTo(4L);
        assertThat(secondCodec.state.toString()).isEqualTo("1:p1;2:p2;3:p3;4:p4;");
        assertThat(admin.listRecords(MODULE, SLOT, 0L, null, 10))
                .extracting(BackupRecord::walSequence)
                .containsExactly(2L, 4L);
        BackupRecord latest = admin.findLatest(MODULE, SLOT).orElseThrow();
        assertThat(latest.walFileIndex()).isEqualTo(1L);
        assertThat(latest.walFile()).isEqualTo("order-0-wal-3-4.bin");
        String json = Files.readString(Path.of(latest.backupPath()), StandardCharsets.UTF_8);
        assertThat(json).contains("\"state\":\"1:p1;2:p2;3:p3;4:p4;\"");
    }

    @Test
    void allowsIdenticalDuplicateSequenceWithinSameFile() throws Exception {
        Path root = tempDir.resolve("wal");
        writeRawFile(root, 1, 1000, List.of(
                new Raw(1, "p1"), new Raw(2, "p2"), new Raw(2, "p2"), new Raw(3, "p3")));
        createEmptyLatestFile(root, 1001, 2000);
        InMemoryBackupAdminPort admin = new InMemoryBackupAdminPort();
        StateCodec codec = new StateCodec();
        BackupWalReplayer worker = worker(root, admin, codec);

        assertThat(worker.loadCompleteFiles()).isEqualTo(3L);
        assertThat(codec.state.toString()).isEqualTo("1:p1;2:p2;3:p3;");
        assertThat(worker.duplicateRecords()).isEqualTo(1L);
        assertThat(worker.lastSequence()).isEqualTo(3L);
        assertThat(worker.savedRecords()).isEqualTo(1L);
        assertThat(admin.findLatest(MODULE, SLOT).orElseThrow().walSequence()).isEqualTo(3L);
    }

    @Test
    void rejectsDuplicateSequenceWithDifferentContent() throws Exception {
        Path root = tempDir.resolve("wal");
        writeRawFile(root, 1, 1000, List.of(
                new Raw(1, "p1"), new Raw(2, "p2"), new Raw(2, "different")));
        createEmptyLatestFile(root, 1001, 2000);
        InMemoryBackupAdminPort admin = new InMemoryBackupAdminPort();
        StateCodec codec = new StateCodec();
        BackupWalReplayer worker = worker(root, admin, codec);

        assertThatThrownBy(worker::loadCompleteFiles)
                .isInstanceOf(WalCorruptionException.class)
                .hasMessageContaining("双重序列号异常");
        // decode 阶段校验失败，整文件不执行、不写备份、不保存备份记录
        assertThat(codec.state.toString()).isEmpty();
        assertThat(worker.appliedRecords()).isZero();
        assertThat(worker.savedRecords()).isZero();
        assertThat(admin.findLatest(MODULE, SLOT)).isEmpty();
    }

    @Test
    void rejectsSequenceGap() throws Exception {
        Path root = tempDir.resolve("wal");
        writeRawFile(root, 1, 1000, List.of(new Raw(1, "p1"), new Raw(3, "p3")));
        createEmptyLatestFile(root, 1001, 2000);
        InMemoryBackupAdminPort admin = new InMemoryBackupAdminPort();
        BackupWalReplayer worker = worker(root, admin, new StateCodec());

        assertThatThrownBy(worker::loadCompleteFiles)
                .isInstanceOf(WalCorruptionException.class)
                .hasMessageContaining("断号");
    }

    @Test
    void rereadsPartialFileAfterRestoreAllowingDuplicateAgainstOriginalWalRecord() throws Exception {
        Path root = tempDir.resolve("wal");
        Path file0 = writeRawFile(root, 1, 1000, List.of(
                new Raw(1, "p1"), new Raw(2, "p2")));
        createEmptyLatestFile(root, 1001, 2000);
        InMemoryBackupAdminPort admin = new InMemoryBackupAdminPort();
        // 模拟上次只备份到文件中间的 seq1：备份文件路径已保存，seq1 已包含在内存 JSON 中
        Path manualBackup = tempDir.resolve("backup/order/0/order-0-backup-1.json");
        Files.createDirectories(manualBackup.getParent());
        Files.writeString(manualBackup,
                "{\"module\":\"ORDER\",\"slot\":0,\"walFile\":\""
                        + file0.getFileName() + "\",\"walFileIndex\":0,"
                        + "\"walSequence\":1,\"state\":\"1:p1;\"}",
                StandardCharsets.UTF_8);
        admin.saveRecords(List.of(new BackupRecord(
                MODULE, SLOT, manualBackup.toString(),
                file0.getFileName().toString(), 0L, 1L)));

        StateCodec codec = new StateCodec();
        BackupWalReplayer worker = worker(root, admin, codec);
        worker.restoreIfNeeded();
        assertThat(worker.restoredRecords()).isEqualTo(1L);
        assertThat(codec.state.toString()).isEqualTo("1:p1;");

        // 重读同一文件：seq1 与原始 WAL 记录一致放行跳过，seq2 新增执行并保存新备份
        assertThat(worker.loadCompleteFiles()).isEqualTo(1L);
        assertThat(worker.duplicateRecords()).isEqualTo(1L);
        assertThat(worker.appliedRecords()).isEqualTo(1L);
        assertThat(worker.savedRecords()).isEqualTo(1L);
        assertThat(worker.lastSequence()).isEqualTo(2L);
        assertThat(codec.state.toString()).isEqualTo("1:p1;2:p2;");
        assertThat(admin.listRecords(MODULE, SLOT, 0L, null, 10))
                .extracting(BackupRecord::walSequence)
                .containsExactly(1L, 2L);
    }

    @Test
    void rejectsDuplicateInLaterFileWithDifferentContentThanOriginalWalRecord() throws Exception {
        Path root = tempDir.resolve("wal");
        writeRawFile(root, 1, 1, List.of(new Raw(1, "p1")));
        createEmptyLatestFile(root, 2, 2);
        InMemoryBackupAdminPort admin = new InMemoryBackupAdminPort();
        StateCodec firstCodec = new StateCodec();
        BackupWalReplayer first = worker(root, admin, firstCodec);
        assertThat(first.loadCompleteFiles()).isEqualTo(1L);
        assertThat(admin.findLatest(MODULE, SLOT).orElseThrow().walSequence()).isEqualTo(1L);

        // 备份覆盖文件0（seq1）之后，后续文件再次出现 seq1 且内容与原 WAL 文件不一致
        writeRawFile(root, 2, 2, List.of(new Raw(1, "different-p1")));
        createEmptyLatestFile(root, 3, 4);
        StateCodec secondCodec = new StateCodec();
        BackupWalReplayer second = worker(root, admin, secondCodec);
        second.restoreIfNeeded();
        assertThatThrownBy(second::loadCompleteFiles)
                .isInstanceOf(WalCorruptionException.class)
                .hasMessageContaining("双重序列号异常")
                .hasMessageContaining("不一致");
    }

    @Test
    void replaysNewBatchFramesWithSingleBatchSequence() throws Exception {
        Path root = tempDir.resolve("wal-batch-frames");
        try (MessageWalWriter writer =
                new MessageWalWriter(root, KIND, SLOT, 1_000)) {
            writer.appendBatch(1L, WalBatchRecord.TypeSource.ORDER_INSERT, List.of(
                    "p1".getBytes(StandardCharsets.UTF_8),
                    "p2".getBytes(StandardCharsets.UTF_8),
                    "p3".getBytes(StandardCharsets.UTF_8)));
            writer.appendBatch(2L, WalBatchRecord.TypeSource.ORDER_UPDATE, List.of(
                    "p4".getBytes(StandardCharsets.UTF_8),
                    "p5".getBytes(StandardCharsets.UTF_8)));
            writer.commit();
        }
        createEmptyLatestFile(root, 1001, 2000);
        InMemoryBackupAdminPort admin = new InMemoryBackupAdminPort();
        StateCodec codec = new StateCodec();
        BackupWalReplayer worker = worker(root, admin, codec);

        assertThat(worker.loadCompleteFiles()).isEqualTo(5L);
        assertThat(worker.appliedRecords()).isEqualTo(5L);
        assertThat(worker.appliedBatches()).isEqualTo(2L);
        // 序列号按批次记录分配：第一批 3 条消息共享 seq=1，第二批 2 条消息共享 seq=2。
        assertThat(worker.lastSequence()).isEqualTo(2L);
        assertThat(codec.state.toString()).isEqualTo("1:p1;1:p2;1:p3;2:p4;2:p5;");
        assertThat(admin.findLatest(MODULE, SLOT).orElseThrow().walSequence()).isEqualTo(2L);
    }

    @Test
    void rereadsSameFileSkippingDuplicateBatchAndAppliesNextBatch() throws Exception {
        Path root = tempDir.resolve("wal-partial-batch");
        Path file0;
        try (MessageWalWriter writer =
                new MessageWalWriter(root, KIND, SLOT, 1_000)) {
            writer.appendBatch(1L, WalBatchRecord.TypeSource.ORDER_INSERT, List.of(
                    "p1".getBytes(StandardCharsets.UTF_8),
                    "p2".getBytes(StandardCharsets.UTF_8),
                    "p3".getBytes(StandardCharsets.UTF_8),
                    "p4".getBytes(StandardCharsets.UTF_8)));
            writer.appendBatch(2L, WalBatchRecord.TypeSource.ORDER_UPDATE, List.of(
                    "p5".getBytes(StandardCharsets.UTF_8),
                    "p6".getBytes(StandardCharsets.UTF_8)));
            writer.commit();
            file0 = writer.currentFile();
        }
        createEmptyLatestFile(root, 1001, 2000);
        InMemoryBackupAdminPort admin = new InMemoryBackupAdminPort();
        // 上次备份覆盖到批次 seq1（批内 4 条记录全部已应用）：重读同一文件时整批 seq1
        // 比对内容一致后跳过（批内记录共享 seq1），只应用并备份批次 seq2。
        Path manualBackup = tempDir.resolve("backup/order/0/order-0-backup-1.json");
        Files.createDirectories(manualBackup.getParent());
        Files.writeString(manualBackup,
                "{\"module\":\"ORDER\",\"slot\":0,\"walFile\":\""
                        + file0.getFileName() + "\",\"walFileIndex\":0,"
                        + "\"walSequence\":1,\"state\":\"1:p1;1:p2;1:p3;1:p4;\"}",
                StandardCharsets.UTF_8);
        admin.saveRecords(List.of(new BackupRecord(
                MODULE, SLOT, manualBackup.toString(),
                file0.getFileName().toString(), 0L, 1L)));

        StateCodec codec = new StateCodec();
        BackupWalReplayer worker = worker(root, admin, codec);
        worker.restoreIfNeeded();
        assertThat(worker.restoredRecords()).isEqualTo(4L);
        assertThat(worker.loadCompleteFiles()).isEqualTo(2L);
        assertThat(worker.duplicateRecords()).isEqualTo(4L);
        assertThat(worker.duplicateBatches()).isEqualTo(1L);
        assertThat(worker.appliedRecords()).isEqualTo(2L);
        assertThat(worker.appliedBatches()).isEqualTo(1L);
        assertThat(worker.lastSequence()).isEqualTo(2L);
        assertThat(codec.state.toString()).isEqualTo("1:p1;1:p2;1:p3;1:p4;2:p5;2:p6;");
    }

    private BackupWalReplayer worker(
            Path root, InMemoryBackupAdminPort admin, StateCodec codec) {
        return new BackupWalReplayer(
                root, KIND, MODULE, SLOT, admin,
                record -> codec.apply(record),
                tempDir.resolve("backup"),
                codec);
    }

    /** 测试用明文 JSON 编解码：state 字符串模拟内存记录集。 */
    private static final class StateCodec implements BackupStateCodec {

        final StringBuilder state = new StringBuilder();

        void apply(WalRecord record) {
            state.append(record.sequence()).append(':')
                    .append(new String(record.payload(), StandardCharsets.UTF_8)).append(';');
        }

        @Override
        public String encode(BackupRecord record) {
            return "{\"module\":\"" + record.module().code()
                    + "\",\"slot\":" + record.slot()
                    + ",\"walFile\":\"" + record.walFile()
                    + "\",\"walFileIndex\":" + record.walFileIndex()
                    + ",\"walSequence\":" + record.walSequence()
                    + ",\"state\":\"" + state + "\"}";
        }

        @Override
        public long decodeAndRestore(String json, BackupRecord record) {
            if (!json.contains("\"walSequence\":" + record.walSequence())
                    || !json.contains("\"walFile\":\"" + record.walFile() + "\"")) {
                throw new IllegalArgumentException("备份 JSON 元数据不匹配");
            }
            String key = "\"state\":\"";
            int start = json.indexOf(key);
            int end = json.lastIndexOf("\"}");
            if (start < 0 || end < start) {
                throw new IllegalArgumentException("备份 JSON 缺少 state");
            }
            state.setLength(0);
            state.append(json, start + key.length(), end);
            long count = 0L;
            for (int i = 0; i < state.length(); i++) {
                if (state.charAt(i) == ';') {
                    count++;
                }
            }
            return count;
        }
    }

    private static Path writeRawFile(
            Path root, long from, long to, List<Raw> records) throws IOException {
        Path file = MessageWalFiles.filePath(root, KIND, SLOT, from, to);
        Files.createDirectories(file.getParent());
        try (FileChannel channel = FileChannel.open(
                file, StandardOpenOption.CREATE, StandardOpenOption.TRUNCATE_EXISTING,
                StandardOpenOption.WRITE)) {
            for (Raw raw : records) {
                byte[] bytes = recordBytes(SLOT, raw.sequence,
                        raw.text.getBytes(StandardCharsets.UTF_8));
                ByteBuffer buffer = ByteBuffer.wrap(bytes);
                while (buffer.hasRemaining()) {
                    channel.write(buffer);
                }
            }
            channel.force(false);
        }
        return file;
    }

    private static void createEmptyLatestFile(Path root, long from, long to)
            throws IOException {
        Path file = MessageWalFiles.filePath(root, KIND, SLOT, from, to);
        Files.createDirectories(file.getParent());
        Files.createFile(file);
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
        ByteBuffer record = ByteBuffer.allocate(WalFormat.RECORD_OVERHEAD + payload.length)
                .order(ByteOrder.LITTLE_ENDIAN);
        record.put(headerBytes).put(payload).putInt((int) crc.getValue());
        return record.array();
    }

    private record Raw(long sequence, String text) {
    }
}
