package com.exchange.wal.restart;

import com.exchange.common.api.WalConsumedModel;
import com.exchange.common.api.WalConsumedQueryResult;
import com.exchange.common.backup.BackupAdminPort;
import com.exchange.common.backup.BackupModule;
import com.exchange.common.backup.BackupRecord;
import com.exchange.common.rpc.RestartReplayControlRecords;
import com.exchange.wal.MessageWalFiles;
import com.exchange.wal.MessageWalKind;
import com.exchange.wal.MessageWalReader;
import com.exchange.wal.WalBatchRecord;
import com.exchange.wal.WalCorruptionException;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayDeque;
import java.util.List;
import java.util.Objects;
import java.util.function.Consumer;

/**
 * 单个 WAL 模型 Slot 的重启回放编排（与具体业务状态机解耦）。
 *
 * <p>调用方提供状态机回放目标和本地产出集合最终写入 Aeron 的出口；本类严格按下面顺序
 * 执行整个重启过程：</p>
 *
 * <ol>
 *   <li>向 WAL 发重启申请，取得业务完成（applied）序列号、已分发序列号与 WAL committed
 *       progress（该 Slot WAL 文件已提交的最高批次序列号）；</li>
 *   <li>取 applied、已分发、committed 三者的较小值作为安全上界，到备份表查询
 *       {@code walSequence <= 安全上界} 的最新备份；</li>
 *   <li>读取该备份文件，把内存状态恢复到备份位点；没有备份记录时由目标恢复创世状态；</li>
 *   <li>从备份位点之后读取 WAL 文件，逐批执行状态回放，直到返回的 WAL committed progress
 *       （含）——备份序列号与 committed progress 之间的批次全部从 WAL 文件读取；批次小于
 *       等于其通道 applied 水位的，回放产出丢弃；大于 applied 水位的产出不立即写 Aeron，而是收集到
 *       本类的本地待投递集合；</li>
 *   <li>调用清空队列回调，再发 WAL 重启完成通知重新开放上游消费；</li>
 *   <li>把本地集合中的产出逐条写入 Aeron，全部成功后才返回。若写入失败，异常向调用方
 *       抛出，剩余产出仍保留在本地，可在条件恢复后调用 {@link #flushPendingOutputs()}
 *       从断点继续；正常 Aeron 消费流程必须等该方法清空集合后再启动。</li>
 * </ol>
 *
 * <p><b>水位控制记录：</b>重启回放可能重新产出 {@code FBRC/SBRC/FARC}。这些记录原消费
 * 消息数对应的水位扣减/回补已在重启前发生，回放时再次携带原值会让 WAL
 * {@code addAndGet} 多增加水位。若 {@code O} 是 Aeron payload {@code byte[]}，本类在写出
 * 前会自动用 {@link RestartReplayControlRecords#watermarkNeutral(byte[])} 规范化；若输出
 * 是包含 payload 的包装类型，可用 {@link #watermarkNeutralFlusher(OutputFlusher)} 包装
 * byte[] 写出回调（或自行规范化）。普通业务流量里的控制记录仍必须携带真实消费消息数，
 * 不得全局置 0。</p>
 *
 * <p><b>状态回放与产出回放分离：</b>{@link Target#replay} 对 (备份位点, WAL committed
 * progress] 的全部批次都执行，因此内存状态完整追到 WAL 已提交上界（覆盖已提交但尚未分发
 * 的批次）；只有大于该批次通道 applied 水位的产出才进入待投递集合。{@link Target#replay}
 * 必须在返回前同步调用传入的产出回调，不得把回调保存到其它线程异步执行。产出对象及其编码
 * 字节由目标负责保持不可变。</p>
 *
 * <p>备份查询只使用 {@link BackupAdminPort#listRecords} 的 {@code toSequence} 上界，
 * 按升序分页取最后一页的最后一条（即不超过安全上界的最大序列号）。本类不写备份表、不
 * 更改 WAL 文件；失败时不发送重启完成通知，WAL 上游消费保持关闭。</p>
 *
 * <p>本类实例只允许执行一次 {@link #replay()}。执行中的异常由调用方记录；需要重新整轮
 * 重启时应重新创建实例，因为 WAL 可能仍保留待完成的重启目标。</p>
 *
 * @param <O> 目标状态机一次回放产出的待写 Aeron 输出类型
 */
public final class WalRestartReplayer<O> {

    /** 默认每页读取的备份记录数。 */
    public static final int DEFAULT_BACKUP_PAGE_SIZE = 256;

    /** WAL 重启申请/完成控制入口（生产通常用 Aeron 客户端实现，测试可直接委托 WalService）。 */
    public interface Control {

        WalConsumedQueryResult requestRestart(WalConsumedModel model, int slot);

        WalConsumedQueryResult completeRestart(WalConsumedModel model, int slot);
    }

    /**
     * 业务状态机的回放目标：加载备份/创世状态，并按 WAL 顺序应用批次。
     *
     * <p>{@code replay} 不判断是否收集产出，只把本次批次产生的输出同步交给
 * {@code outputs}；编排器已按本批次是否超过该通道 applied 水位决定收集或丢弃。</p>
     */
    public interface Target<O> {

        /** 备份表没有可用记录时，把状态机重置为创世状态。 */
        void restoreGenesis();

        /** 读取备份文件并恢复内存记录；实现必须校验 JSON 与 {@code record} 元数据一致。 */
        void restoreBackup(BackupRecord record, String backupJson);

        /** 回放一个 WAL 批次，并把该批产出同步交给 {@code outputs}。 */
        void replay(WalBatchRecord batch, Consumer<O> outputs);
    }

    /** 把一条本地暂存的产出写入 Aeron；必须只在实际写入成功后返回，失败时抛异常。 */
    @FunctionalInterface
    public interface OutputFlusher<O> {

        void flush(O output);
    }

    /**
     * 为 payload 写出回调增加回放控制记录规范化：仅把 FBRC/SBRC/FARC 的 consumedCount
     * 置 0，再交给 {@code delegate}；其它输出字节原样传递。仅用于本重启回放器的输出。
     */
    public static OutputFlusher<byte[]> watermarkNeutralFlusher(
            OutputFlusher<byte[]> delegate) {
        Objects.requireNonNull(delegate, "delegate must not be null");
        return output -> delegate.flush(
                RestartReplayControlRecords.watermarkNeutral(output));
    }

    /** 重启回放结果，供日志、测试和调用方核对水位及产出数量。 */
    public record Result(
            WalConsumedQueryResult restartSnapshot,
            WalConsumedQueryResult completionSnapshot,
            long consumedSeq,
            long distributedSeq,
            long committedSeq,
            long backupSeq,
            boolean restoredFromBackup,
            int replayedBatches,
            int replayedRecords,
            int bufferedOutputs,
            int flushedOutputs) {
    }

    /** 重启完成已通知 WAL 后，把本地产出写入 Aeron 失败；剩余条目仍可重试。 */
    public static final class OutputFlushException extends IllegalStateException {

        private final int remainingOutputs;

        OutputFlushException(String message, int remainingOutputs, Throwable cause) {
            super(message, cause);
            this.remainingOutputs = remainingOutputs;
        }

        /** 尚未成功写入的本地产出数。 */
        public int remainingOutputs() {
            return remainingOutputs;
        }
    }

    private final Control control;
    private final BackupAdminPort admin;
    private final BackupModule module;
    private final int slot;
    private final Path walRoot;
    private final Target<O> target;
    private final Runnable clearQueues;
    private final OutputFlusher<O> outputFlusher;
    private final int backupPageSize;
    private final WalConsumedModel model;
    private final MessageWalKind kind;
    private final MessageWalReader reader;
    private final ArrayDeque<O> pendingOutputs = new ArrayDeque<>();

    private boolean started;
    private boolean completionSent;
    private int totalBufferedOutputs;
    private int totalFlushedOutputs;

    public WalRestartReplayer(
            Control control,
            BackupAdminPort admin,
            BackupModule module,
            int slot,
            Path walRoot,
            Target<O> target,
            Runnable clearQueues,
            OutputFlusher<O> outputFlusher) {
        this(control, admin, module, slot, walRoot, target, clearQueues, outputFlusher,
                DEFAULT_BACKUP_PAGE_SIZE);
    }

    public WalRestartReplayer(
            Control control,
            BackupAdminPort admin,
            BackupModule module,
            int slot,
            Path walRoot,
            Target<O> target,
            Runnable clearQueues,
            OutputFlusher<O> outputFlusher,
            int backupPageSize) {
        this.control = Objects.requireNonNull(control, "control must not be null");
        this.admin = Objects.requireNonNull(admin, "admin must not be null");
        this.module = Objects.requireNonNull(module, "module must not be null");
        if (slot < 0) {
            throw new IllegalArgumentException("slot must be >= 0: " + slot);
        }
        this.slot = slot;
        this.walRoot = Objects.requireNonNull(walRoot, "walRoot must not be null");
        this.target = Objects.requireNonNull(target, "target must not be null");
        this.clearQueues = Objects.requireNonNull(clearQueues, "clearQueues must not be null");
        this.outputFlusher =
                Objects.requireNonNull(outputFlusher, "outputFlusher must not be null");
        if (backupPageSize < 1) {
            throw new IllegalArgumentException(
                    "backupPageSize must be >= 1: " + backupPageSize);
        }
        this.backupPageSize = backupPageSize;
        this.model = switch (module) {
            case ORDER -> WalConsumedModel.ORDER_SLOT;
            case ACCOUNT -> WalConsumedModel.ACCOUNT_SLOT;
        };
        this.kind = switch (module) {
            case ORDER -> MessageWalKind.ORDER;
            case ACCOUNT -> MessageWalKind.ACCOUNT;
        };
        this.reader = new MessageWalReader(walRoot, kind, slot);
    }

    /**
     * 完整执行一次“重启申请 → 选备份 → 恢复/回放到 WAL committed progress → 清空下游入口 →
     * 通知重启完成 → 投递暂存产出”。只有本地集合清空后才返回。
     */
    public synchronized Result replay() {
        if (started) {
            throw new IllegalStateException("WAL restart replay has already been executed");
        }
        started = true;

        WalConsumedQueryResult snapshot = requireResponse(
                "requestRestart", control.requestRestart(model, slot));
        long consumedSeq = snapshot.replayConsumedSequence();
        long distributedSeq = snapshot.distributedSequence();
        long committedSeq = snapshot.walCommittedSequence();
        if (committedSeq < consumedSeq || committedSeq < distributedSeq) {
            throw new IllegalStateException(
                    "WAL committed progress is behind replay watermarks: committed="
                            + committedSeq + " applied=" + consumedSeq
                            + " distributed=" + distributedSeq
                            + " for " + model.apiName() + " slot=" + slot);
        }
        if (distributedSeq == 0L && consumedSeq > 0L) {
            // 不能把 0 当作“没有已分发记录”去重建一个空状态：这通常是 WAL 实例重启后
            // 内存已分发水位丢失，继续会静默丢掉已消费状态。保持 WAL 关闸并失败。
            throw new IllegalStateException(
                    "WAL distributed sequence is 0 while replay-applied sequence is "
                            + consumedSeq + ": distributed watermark is unavailable for "
                            + model.apiName() + " slot=" + slot);
        }
        if (committedSeq == 0L && consumedSeq == 0L && distributedSeq == 0L
                && hasDurableReplayHistory()) {
            // 三者均为 0 且已有 WAL/备份，说明进度仍不可用，不能用“从创世空状态回放”蒙混。
            throw new IllegalStateException(
                    "WAL applied/distributed/committed sequences are all 0 but durable WAL or "
                            + "backup exists: replay watermarks are unavailable for "
                            + model.apiName() + " slot=" + slot);
        }

        long safeSeq = Math.min(consumedSeq, Math.min(distributedSeq, committedSeq));
        BackupRecord backup = findLatestBackupAtOrBefore(safeSeq);
        long baseSeq;
        boolean restoredFromBackup = backup != null;
        if (backup != null) {
            baseSeq = backup.walSequence();
            target.restoreBackup(backup, readBackup(backup));
        } else {
            baseSeq = 0L;
            target.restoreGenesis();
        }

        // 备份位点到 WAL committed progress 之间的批次全部从 WAL 文件读取回放；
        // 即使 distributed / applied 落后于 committed，也能补齐已提交未分发的批次。
        long[] counts = replayWal(baseSeq, committedSeq, snapshot);

        clearQueues.run();
        WalConsumedQueryResult completed = requireResponse(
                "completeRestart", control.completeRestart(model, slot));
        completionSent = true;

        flushPendingOutputs();
        return new Result(
                snapshot,
                completed,
                consumedSeq,
                distributedSeq,
                committedSeq,
                baseSeq,
                restoredFromBackup,
                Math.toIntExact(counts[0]),
                Math.toIntExact(counts[1]),
                totalBufferedOutputs,
                totalFlushedOutputs);
    }

    /**
     * 重试写本地暂存的产出；必须已成功发出重启完成通知。逐条写入并在每条成功后从集合
     * 移除，失败时抛出 {@link OutputFlushException} 且保留未写条目。
     */
    public synchronized void flushPendingOutputs() {
        if (!completionSent) {
            throw new IllegalStateException(
                    "WAL restart completion has not been sent; cannot flush replay outputs");
        }
        while (!pendingOutputs.isEmpty()) {
            O output = pendingOutputs.peekFirst();
            O replayOutput = normalizeReplayOutput(output);
            try {
                outputFlusher.flush(replayOutput);
            } catch (RuntimeException e) {
                throw new OutputFlushException(
                        "failed to flush replay output after WAL restart completion: "
                                + "remainingOutputs=" + pendingOutputs.size(),
                        pendingOutputs.size(), e);
            }
            pendingOutputs.removeFirst();
            totalFlushedOutputs++;
        }
    }

    /**
     * payload 字节输出自动做水位控制记录规范化；其它类型原样交给 flusher（包装类型可在
     * flusher 内调用 {@link RestartReplayControlRecords#watermarkNeutral(byte[])}）。
     */
    @SuppressWarnings("unchecked")
    private O normalizeReplayOutput(O output) {
        if (output instanceof byte[] payload) {
            return (O) RestartReplayControlRecords.watermarkNeutral(payload);
        }
        return output;
    }

    /** 尚未成功写入 Aeron 的本地产出，按回放产生顺序返回只读视图。 */
    public synchronized List<O> pendingOutputs() {
        return List.copyOf(pendingOutputs);
    }

    private WalConsumedQueryResult requireResponse(
            String operation, WalConsumedQueryResult response) {
        if (response == null) {
            throw new IllegalStateException("WAL " + operation + " returned no response");
        }
        if (response.model() != model || response.slot() != slot) {
            throw new IllegalStateException(
                    "WAL " + operation + " response target mismatch: expected="
                            + model.apiName() + "/" + slot + " actual="
                            + response.model().apiName() + "/" + response.slot());
        }
        try {
            response.replayConsumedSequence();
            response.distributedSequence();
        } catch (IllegalArgumentException e) {
            throw new IllegalStateException(
                    "WAL " + operation + " response is missing consumed/distributed sequence: "
                            + e.getMessage(), e);
        }
        return response;
    }

    private BackupRecord findLatestBackupAtOrBefore(long safeSeq) {
        if (safeSeq <= 0L) {
            return null;
        }
        long cursor = 0L;
        BackupRecord latest = null;
        while (true) {
            List<BackupRecord> page = admin.listRecords(
                    module, slot, cursor, safeSeq, backupPageSize);
            if (page == null) {
                throw new IllegalStateException("backup table returned null record page");
            }
            for (BackupRecord record : page) {
                if (record == null) {
                    throw new IllegalStateException("backup table returned a null record");
                }
                if (record.module() != module || record.slot() != slot) {
                    throw new IllegalStateException(
                            "backup record target mismatch: expected="
                                    + module.code() + "/" + slot + " actual="
                                    + record.module().code() + "/" + record.slot());
                }
                if (record.walSequence() <= cursor || record.walSequence() > safeSeq) {
                    throw new IllegalStateException(
                            "backup query returned out-of-range sequence: cursor=" + cursor
                                    + " safeSeq=" + safeSeq + " actual="
                                    + record.walSequence());
                }
                latest = record;
                cursor = record.walSequence();
            }
            if (page.size() < backupPageSize) {
                return latest;
            }
        }
    }

    private boolean hasDurableReplayHistory() {
        if (admin.findLatest(module, slot).isPresent()) {
            return true;
        }
        for (MessageWalFiles.FileRange file : MessageWalFiles.files(walRoot, kind, slot)) {
            try {
                if (Files.size(file.path()) > 0L) {
                    return true;
                }
            } catch (IOException e) {
                throw new IllegalStateException(
                        "failed to inspect WAL file for replay guard: " + file.path(), e);
            }
        }
        return false;
    }

    private static String readBackup(BackupRecord backup) {
        try {
            return Files.readString(Path.of(backup.backupPath()), StandardCharsets.UTF_8);
        } catch (IOException e) {
            throw new IllegalStateException(
                    "failed to read WAL replay backup: " + backup.backupPath(), e);
        }
    }

    /**
     * 从 {@code baseSeq} 后开始读取 WAL 文件到 {@code committedSeq} 闭区间；返回
     * {@code [回放批次数, 回放业务记录数]}。备份位点与 WAL committed progress 之间的
     * 批次全部从 WAL 文件读取。
     */
    private long[] replayWal(
            long baseSeq, long committedSeq, WalConsumedQueryResult snapshot) {
        long[] counts = new long[2];
        if (committedSeq <= baseSeq) {
            return counts;
        }
        long[] next = {baseSeq + 1L};
        List<MessageWalFiles.FileRange> files = MessageWalFiles.files(walRoot, kind, slot);
        for (int index = 0; index < files.size() && next[0] <= committedSeq; index++) {
            MessageWalFiles.FileRange file = files.get(index);
            if (file.to() < next[0]) {
                continue;
            }
            if (file.from() > committedSeq) {
                break;
            }
            boolean lastFile = index == files.size() - 1;
            reader.scanBatchesWithOffsets(
                    file.path(), 0L, lastFile,
                    (batch, startOffset, endOffset) -> {
                        long sequence = batch.sequence();
                        if (sequence <= baseSeq) {
                            return;
                        }
                        if (sequence > committedSeq) {
                            return;
                        }
                        if (sequence < next[0]) {
                            throw new WalCorruptionException(
                                    "WAL restart replay duplicate or out-of-order sequence: "
                                            + "lastReplayed=" + (next[0] - 1L)
                                            + " actual=" + sequence
                                            + " file=" + file.path());
                        }
                        if (sequence != next[0]) {
                            throw new WalCorruptionException(
                                    "WAL restart replay sequence gap: expected=" + next[0]
                                            + " actual=" + sequence + " file=" + file.path());
                        }
                        if (batch.slotSource() != slot) {
                            throw new IllegalStateException(
                                    "WAL restart replay slot mismatch: expected=" + slot
                                            + " actual=" + batch.slotSource());
                        }
                        replayBatch(batch, snapshot);
                        counts[0]++;
                        counts[1] += batch.recordCount();
                        next[0] = sequence + 1L;
                    });
        }
        if (next[0] != committedSeq + 1L) {
            throw new IllegalStateException(
                    "WAL restart replay did not reach committed sequence: target="
                            + committedSeq + " reached=" + (next[0] - 1L));
        }
        return counts;
    }

    private void replayBatch(WalBatchRecord batch, WalConsumedQueryResult snapshot) {
        Consumer<O> outputs;
        if (shouldBufferOutputs(batch, snapshot)) {
            outputs = output -> {
                if (output == null) {
                    throw new IllegalArgumentException(
                            "replay output must not be null: sequence=" + batch.sequence());
                }
                pendingOutputs.addLast(output);
                totalBufferedOutputs++;
            };
        } else {
            outputs = ignored -> {
                // 该批次已被消费：状态仍需回放，但产出不能再次投递。
            };
        }
        target.replay(batch, outputs);
    }

    /**
     * 是否收集该批次的产出。Order 按两个输入 lane 各自的 applied 水位判断；Account 使用
     * 共享 ACCOUNT 通道。LEGACY_MESSAGE 没有 lane 元信息，保守使用模型级消费上界。
     */
    private boolean shouldBufferOutputs(
            WalBatchRecord batch, WalConsumedQueryResult snapshot) {
        return switch (batch.typeSource()) {
            case ORDER_INSERT -> batch.sequence()
                    > snapshot.sequence(WalConsumedQueryResult.ORDER_INSERT_CONSUMED_SEQ);
            case ORDER_UPDATE -> batch.sequence()
                    > snapshot.sequence(WalConsumedQueryResult.ORDER_UPDATE_CONSUMED_SEQ);
            case ACCOUNT -> batch.sequence()
                    > snapshot.sequence(WalConsumedQueryResult.ACCOUNT_CONSUMED_SEQ);
            case LEGACY_MESSAGE -> batch.sequence() > snapshot.replayConsumedSequence();
        };
    }
}
