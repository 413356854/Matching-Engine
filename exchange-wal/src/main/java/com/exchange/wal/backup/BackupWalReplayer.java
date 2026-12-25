package com.exchange.wal.backup;

import com.exchange.common.backup.BackupAdminPort;
import com.exchange.common.backup.BackupModule;
import com.exchange.common.backup.BackupRecord;
import com.exchange.wal.MessageWalFiles;
import com.exchange.wal.MessageWalKind;
import com.exchange.wal.MessageWalReader;
import com.exchange.wal.MessageWalWriter;
import com.exchange.wal.WalBatchRecord;
import com.exchange.wal.WalCorruptionException;
import com.exchange.wal.WalReadResult;
import com.exchange.wal.WalRecord;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.AtomicMoveNotSupportedException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

/**
 * 单个 Slot 的备份模式回放核心：
 *
 * <ol>
 *   <li>启动时查询备份表最新记录（记录内容是内存备份文件路径 + 备份覆盖到的 WAL 位点）；
 *       没有记录从 WAL 文件索引 0 开始，有记录则读取备份文件路径指向的明文 JSON 备份文件，
 *       通过 {@link BackupStateCodec} 恢复内存记录集，再从备份位点（下一 WAL 文件或文件内
 *       已备份序号之后）继续加载；</li>
 *   <li>加载 WAL 文件前查询 WAL 文件列表，只有当待加载文件不是当前最新文件时才加载；
 *       若它仍是最新文件则返回等待，由调用方休眠后重试；</li>
 *   <li>整文件通过 {@link MessageWalReader} 按批次帧读取：先校验批次
 *       {@code sequence/recordCount/records/typeSource/slotSource} 与外层 CRC；序列号按
 *       <b>批次记录</b>计，decode 阶段严格按批次 {@code sequence} +1 连续检查（旧单条帧
 *       兼容为单记录批次，因此旧文件同样按此规则）：</li>
 *   <li>重复批次序列号对比已加载批次内容（位点 + typeSource + slotSource + recordCount +
 *       各 payload）：先比本轮/当前文件中已加载的批次，再比对 WAL 目录中该序列号的原始批次；
 *       一致放行（整批跳过执行），不一致抛出“双重序列号异常”；断号抛出“序列号断号异常”；</li>
 *   <li>对通过检查的新批次按批内记录顺序执行内存逻辑（批内记录共享该批次 sequence），
 *       整文件执行完后由备份线程把当前内存记录集
 *       写成备份目录下的明文 JSON 文件，并调度 admin 接口保存备份记录（备份文件路径）。</li>
 * </ol>
 *
 * <p>非线程安全问题由本类内部同步；Order/Account 备份回放器可多线程轮询调用
 * {@link #loadCompleteFiles()}，但同一 Slot 的实际加载是串行的。</p>
 */
public final class BackupWalReplayer {

    /** 单条 WAL 记录执行回调（Order / Account 各自实现内存状态更新）。 */
    @FunctionalInterface
    public interface RecordExecutor {
        void apply(WalRecord record);
    }

    private final Path walRoot;
    private final MessageWalKind kind;
    private final BackupModule module;
    private final int slot;
    private final BackupAdminPort admin;
    private final RecordExecutor executor;
    private final MessageWalReader reader;
    private final Path backupDir;
    private final BackupStateCodec codec;

    private volatile boolean restored;
    private volatile long lastSequence;
    private long restoredLastSequence;
    private int nextFileIndex;
    /** 重复批次序列号校验时缓存的原始 WAL 批次记录（只保存实际被重复引用的批次）。 */
    private final Map<Long, WalBatchRecord> duplicateReferenceCache = new HashMap<>();

    private volatile long restoredRecords;
    private volatile long appliedRecords;
    private volatile long duplicateRecords;
    private volatile long appliedBatches;
    private volatile long duplicateBatches;
    private volatile long savedRecords;
    private volatile long adminDuplicateRecords;

    public BackupWalReplayer(
            Path walRoot,
            MessageWalKind kind,
            BackupModule module,
            int slot,
            BackupAdminPort admin,
            RecordExecutor executor,
            Path backupDir,
            BackupStateCodec codec) {
        if (walRoot == null) {
            throw new IllegalArgumentException("walRoot must not be null");
        }
        if (kind == null) {
            throw new IllegalArgumentException("kind must not be null");
        }
        if (module == null) {
            throw new IllegalArgumentException("module must not be null");
        }
        if (slot < 0) {
            throw new IllegalArgumentException("slot must be >= 0: " + slot);
        }
        if (admin == null) {
            throw new IllegalArgumentException("admin must not be null");
        }
        if (executor == null) {
            throw new IllegalArgumentException("executor must not be null");
        }
        if (backupDir == null) {
            throw new IllegalArgumentException("backupDir must not be null");
        }
        if (codec == null) {
            throw new IllegalArgumentException("codec must not be null");
        }
        this.walRoot = walRoot;
        this.kind = kind;
        this.module = module;
        this.slot = slot;
        this.admin = admin;
        this.executor = executor;
        this.backupDir = backupDir;
        this.codec = codec;
        this.reader = new MessageWalReader(walRoot, kind, slot);
    }

    /** 首次调用时从 admin 备份表恢复历史内存记录；之后幂等。 */
    public synchronized void restoreIfNeeded() {
        if (!restored) {
            restoreFromAdmin();
        }
    }

    private void restoreFromAdmin() {
        Optional<BackupRecord> latest = admin.findLatest(module, slot);
        if (latest.isEmpty()) {
            lastSequence = 0L;
            restoredLastSequence = 0L;
            nextFileIndex = 0;
            restoredRecords = 0L;
            duplicateReferenceCache.clear();
            restored = true;
            return;
        }
        BackupRecord record = latest.get();
        if (record.module() != module || record.slot() != slot) {
            throw new WalCorruptionException(
                    "备份记录 module/slot 不匹配: expected=" + module.code() + "/" + slot
                            + " actual=" + record.module().code() + "/" + record.slot());
        }
        String json;
        try {
            json = Files.readString(Path.of(record.backupPath()), StandardCharsets.UTF_8);
        } catch (IOException e) {
            throw new IllegalStateException(
                    "读取备份文件失败: " + record.backupPath() + " (" + e.getMessage() + ")", e);
        }
        long restoredCount = codec.decodeAndRestore(json, record);
        restoredLastSequence = record.walSequence();
        lastSequence = restoredLastSequence;
        restoredRecords = restoredCount;
        duplicateReferenceCache.clear();
        resolveStartFileIndex(record);
        restored = true;
    }

    /**
     * 根据最新备份记录定位继续加载的 WAL 文件索引：备份覆盖了整个 walFile 时从下一文件开始；
     * 若备份序号落在文件中间（或文件列表变化后只能按序号区间定位），重读该文件（已备份序号
     * 在 decode 阶段按重复序列号校验后跳过）；找不到对应文件时从第一个 from 大于备份序号的
     * 文件开始，或等待新文件出现。
     */
    private void resolveStartFileIndex(BackupRecord latest) {
        List<MessageWalFiles.FileRange> files = MessageWalFiles.files(walRoot, kind, slot);
        int start = -1;
        for (int i = 0; i < files.size(); i++) {
            if (files.get(i).path().getFileName().toString().equals(latest.walFile())) {
                MessageWalFiles.FileRange range = files.get(i);
                start = latest.walSequence() >= fileLastSequence(range) ? i + 1 : i;
                break;
            }
        }
        if (start < 0) {
            for (int i = 0; i < files.size(); i++) {
                MessageWalFiles.FileRange range = files.get(i);
                if (range.from() <= latest.walSequence()
                        && latest.walSequence() <= range.to()) {
                    start = latest.walSequence() >= fileLastSequence(range) ? i + 1 : i;
                    break;
                }
            }
        }
        if (start < 0) {
            for (int i = 0; i < files.size(); i++) {
                if (files.get(i).from() > latest.walSequence()) {
                    start = i;
                    break;
                }
            }
        }
        if (start < 0) {
            // 文件尚未出现/已被清理：等待新文件；无任何文件时从 0 开始。
            start = files.isEmpty() ? 0 : files.size();
        }
        nextFileIndex = start;
    }

    /**
     * 该 WAL 文件实际覆盖到的最后一条记录序列号。批次不可拆分，文件可能因“剩余容量放不下
     * 下一批”而提前滚动（实际末序号小于文件名 to），因此恢复定位时以实际末序号判断能否
     * 从下一个文件继续，避免把已备份的整个文件重复扫描。
     */
    private long fileLastSequence(MessageWalFiles.FileRange range) {
        WalReadResult result = reader.readFile(range.path());
        return result.records().isEmpty() ? range.from() - 1L : result.lastSequence();
    }

    /**
     * 同步加载当前所有「非最新」WAL 文件；遇到最新文件（或暂无文件）即返回，由调用方休眠
     * 等待其滚动为非最新文件后再继续。
     *
     * @return 本次新执行并已备份的记录数（不含恢复/重复放行记录）
     */
    public synchronized long loadCompleteFiles() {
        restoreIfNeeded();
        long appliedBefore = appliedRecords;
        while (true) {
            List<MessageWalFiles.FileRange> files = MessageWalFiles.files(walRoot, kind, slot);
            if (nextFileIndex >= files.size()) {
                break;
            }
            if (nextFileIndex == files.size() - 1) {
                // 待加载文件就是当前最新文件：不加载，等待它成为非最新文件。
                break;
            }
            MessageWalFiles.FileRange file = files.get(nextFileIndex);
            processFile(file, nextFileIndex);
            nextFileIndex++;
        }
        return appliedRecords - appliedBefore;
    }

    private void processFile(MessageWalFiles.FileRange file, int fileIndex) {
        WalReadResult readResult = reader.readFile(file.path());
        if (readResult.tailTruncated()) {
            throw new WalCorruptionException(
                    "消息 WAL 文件存在残缺尾记录但已不是最新文件: " + file.path());
        }
        List<WalBatchRecord> newBatches = validateDecode(file, readResult.batches());
        if (newBatches.isEmpty()) {
            return;
        }
        long appliedPayloadRecords = 0L;
        for (WalBatchRecord batch : newBatches) {
            for (byte[] payload : batch.records()) {
                executor.apply(new WalRecord(
                        batch.sequence(), MessageWalWriter.EVENT_MESSAGE, payload));
                appliedPayloadRecords++;
            }
        }
        long lastApplied = newBatches.get(newBatches.size() - 1).sequence();
        String walFileName = file.path().getFileName().toString();
        writeBackupFile(walFileName, fileIndex, lastApplied);
        appliedRecords += appliedPayloadRecords;
        appliedBatches += newBatches.size();
        lastSequence = lastApplied;
    }

    /** 备份线程把内存记录写成本地明文 JSON 文件，再调度 admin 保存备份文件路径。 */
    private void writeBackupFile(String walFileName, int fileIndex, long walSequence) {
        Path backupFile = backupFile(walSequence);
        BackupRecord record = new BackupRecord(
                module, slot, backupFile.toString(), walFileName, fileIndex, walSequence);
        String json = codec.encode(record);
        writeAtomically(backupFile, json);
        BackupAdminPort.SaveResult result = admin.saveRecords(List.of(record));
        savedRecords += result.saved();
        adminDuplicateRecords += result.duplicates();
    }

    private Path backupFile(long walSequence) {
        return backupDir.toAbsolutePath().normalize()
                .resolve(kind.directoryName())
                .resolve(Integer.toString(slot))
                .resolve(kind.directoryName() + "-" + slot + "-backup-" + walSequence + ".json");
    }

    private static void writeAtomically(Path target, String content) {
        try {
            Files.createDirectories(target.getParent());
            Path temp = target.resolveSibling(
                    target.getFileName() + ".tmp." + ProcessHandle.current().pid()
                            + "." + System.nanoTime());
            Files.writeString(
                    temp,
                    content,
                    StandardCharsets.UTF_8,
                    StandardOpenOption.CREATE_NEW,
                    StandardOpenOption.WRITE);
            try {
                Files.move(
                        temp,
                        target,
                        StandardCopyOption.ATOMIC_MOVE,
                        StandardCopyOption.REPLACE_EXISTING);
            } catch (AtomicMoveNotSupportedException e) {
                Files.move(temp, target, StandardCopyOption.REPLACE_EXISTING);
            }
        } catch (IOException e) {
            throw new UncheckedIOException("写入备份文件失败: " + target, e);
        }
    }

    /**
     * decode 阶段批次序列号连续检查：严格按 lastSequence+1 前进（一个批次一个号）；重复
     * 批次序列号与已加载批次比对内容一致则整批放行（跳过执行），不一致抛“双重序列号异常”；
     * 断号抛“序列号断号异常”。批内记录不再参与序列号校验。
     */
    private List<WalBatchRecord> validateDecode(
            MessageWalFiles.FileRange file, List<WalBatchRecord> batches) {
        List<WalBatchRecord> newBatches = new ArrayList<>(batches.size());
        long expectedNext = lastSequence + 1L;
        for (int i = 0; i < batches.size(); i++) {
            WalBatchRecord batch = batches.get(i);
            long sequence = batch.sequence();
            if (sequence == expectedNext) {
                newBatches.add(batch);
                expectedNext++;
            } else if (sequence > expectedNext) {
                throw gapException(file, expectedNext, sequence);
            } else {
                WalBatchRecord loaded = findLoadedBatch(batches, i, sequence);
                if (loaded == null) {
                    throw new WalCorruptionException(
                            "双重序列号异常: module=" + module.code()
                                    + " slot=" + slot + " sequence=" + sequence
                                    + " 未找到已加载序列号批次 file=" + file.path());
                }
                if (!sameContent(loaded, batch)) {
                    throw new WalCorruptionException(
                            "双重序列号异常: module=" + module.code()
                                    + " slot=" + slot + " sequence=" + sequence
                                    + " 批次内容与已加载批次不一致 file=" + file.path());
                }
                duplicateBatches++;
                duplicateRecords += batch.recordCount();
            }
        }
        return newBatches;
    }

    /**
     * 查询已加载的某批次序列号内容：优先当前文件已读取的前序批次，其次缓存，最后读取
     * WAL 目录中该序列号的原始 WAL 批次（此前文件已加载/已备份，原始 WAL 文件仍在目录中）。
     */
    private WalBatchRecord findLoadedBatch(
            List<WalBatchRecord> batches, int beforeIndex, long sequence) {
        for (int i = 0; i < beforeIndex; i++) {
            WalBatchRecord candidate = batches.get(i);
            if (candidate.sequence() == sequence) {
                return candidate;
            }
        }
        WalBatchRecord cached = duplicateReferenceCache.get(sequence);
        if (cached != null) {
            return cached;
        }
        WalBatchRecord stored = findWalBatch(sequence);
        if (stored != null) {
            duplicateReferenceCache.put(sequence, stored);
        }
        return stored;
    }

    private WalBatchRecord findWalBatch(long sequence) {
        for (MessageWalFiles.FileRange range : MessageWalFiles.files(walRoot, kind, slot)) {
            if (range.from() <= sequence && sequence <= range.to()) {
                WalReadResult result = reader.readFile(range.path());
                for (WalBatchRecord batch : result.batches()) {
                    if (batch.sequence() == sequence) {
                        return batch;
                    }
                }
                return null;
            }
        }
        return null;
    }

    private static boolean sameContent(WalBatchRecord left, WalBatchRecord right) {
        if (left.sequence() != right.sequence()
                || left.slotSource() != right.slotSource()
                || left.typeSource() != right.typeSource()
                || left.recordCount() != right.recordCount()) {
            return false;
        }
        for (int i = 0; i < left.recordCount(); i++) {
            if (!Arrays.equals(left.records().get(i), right.records().get(i))) {
                return false;
            }
        }
        return true;
    }

    private WalCorruptionException gapException(
            MessageWalFiles.FileRange file, long expected, long actual) {
        return new WalCorruptionException(
                "序列号断号异常: module=" + module.code() + " slot=" + slot
                        + " expected=" + expected + " got=" + actual
                        + (file == null ? "" : " file=" + file.path()));
    }

    public Path walRoot() {
        return walRoot;
    }

    public MessageWalKind kind() {
        return kind;
    }

    public BackupModule module() {
        return module;
    }

    public int slot() {
        return slot;
    }

    public Path backupDir() {
        return backupDir;
    }

    public boolean isRestored() {
        return restored;
    }

    /** 当前已加载到的最后一个批次序列号（含从备份恢复的序列号）。 */
    public long lastSequence() {
        return lastSequence;
    }

    /** 从最新备份 JSON 恢复的内存记录条数。 */
    public long restoredRecords() {
        return restoredRecords;
    }

    public long appliedRecords() {
        return appliedRecords;
    }

    /** 本次运行新应用的 WAL 批次记录数。 */
    public long appliedBatches() {
        return appliedBatches;
    }

    /** decode 阶段发现并整批放行的重复批次数。 */
    public long duplicateBatches() {
        return duplicateBatches;
    }

    /** decode 阶段发现并放行的重复序列号业务消息条数（批内 records 数累计）。 */
    public long duplicateRecords() {
        return duplicateRecords;
    }

    /** 本次运行通过 admin 接口新保存的备份记录（备份文件路径）数。 */
    public long savedRecords() {
        return savedRecords;
    }

    /** admin 侧判定为幂等重复（同序列号同路径/位点）的备份记录数。 */
    public long adminDuplicateRecords() {
        return adminDuplicateRecords;
    }

    public synchronized int nextFileIndex() {
        return nextFileIndex;
    }
}
