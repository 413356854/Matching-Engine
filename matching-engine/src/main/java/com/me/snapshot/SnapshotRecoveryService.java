package com.me.snapshot;

import com.me.account.recovery.AccountSnapshotRecovery;
import com.me.admin.service.OffsetSeqArchiveService;
import com.me.admin.service.OffsetSeqWatermarkView;
import com.me.order.recovery.OrderInputOffsetAlignment;
import com.me.order.recovery.OrderSnapshotRecovery;
import com.me.seq.service.SeqQueueService;
import com.me.snapshot.dto.SnapshotBackupDetail;
import com.me.snapshot.dto.SnapshotBackupRecord;
import com.me.snapshot.dto.SnapshotPayload;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.concurrent.atomic.AtomicBoolean;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.SmartLifecycle;
import org.springframework.stereotype.Service;

/**
 * 启动恢复第一阶段（phase 10）的瘦协调器：选择并加载快照、校验文件，然后把
 * 各模块自己的状态恢复委托给 order / account 模块。
 *
 * <h2>整体流程</h2>
 * <ol>
 *   <li><b>关闭并清空队列</b>：先调用 {@code SeqQueueService.clearQueues()} 关闭
 *       account / order 的 freeze / freeze-ack / settle 队列开关并清空残留消息；</li>
 *   <li><b>选快照</b>：按 {@code tb_offset_seq} 选择（{@code snapshot.account_seq <=
 *       account.op_seq} 且 {@code snapshot.order_seq <= order.op_seq} 的最新一条）；</li>
 *   <li><b>读文件并校验</b>：格式版本、SHA-256、账户/委托/订单簿引用关系、冻结不变量；</li>
 *   <li><b>委托恢复</b>：{@link OrderSnapshotRecovery} 校验 Kafka 拓扑并恢复订单 /
 *       订单簿 / orderSeq / 委托链路水位，{@link OrderInputOffsetAlignment} 对齐
 *       输入消费 offset；</li>
 *   <li><b>账户恢复</b>：{@link AccountSnapshotRecovery} 恢复账户、accountSeq 与
 *       账户链路水位；</li>
 *   <li><b>回放基线</b>：各模块的 {@code restore} 已把自己的快照水位写入模块私有
 *       基线，phase 70 由各模块从 {@code opSeq + 1} 开始回放，不从 0 全量加载；</li>
 *   <li><b>放行</b>：标记 READY；committer / consumer 在 WAL 回放（phase 70）之后启动。</li>
 * </ol>
 *
 * <h2>关键不变量</h2>
 * <ul>
 *   <li>本阶段不执行任何输入重放；快照之后的输入全部由 phase 70 的 seq WAL 回放；</li>
 *   <li>消费位点不能退到快照之前，否则会重复执行快照已包含的记录；</li>
 *   <li>任何校验失败都向上抛出，阻止 consumer 带着部分状态启动。</li>
 * </ul>
 *
 * <p>phase=10，早于 {@code ModuleCommitPipeline(50)}、{@code SeqWatermarkClient(56)}、
 * {@code SeqModuleReplayService(70)} 和 {@code KafkaConsumerManager(100)}。
 */
@Service
@ConditionalOnProperty(name = "app.kafka.enabled", havingValue = "true", matchIfMissing = true)
public class SnapshotRecoveryService implements SmartLifecycle {

    private static final Logger log = LoggerFactory.getLogger(SnapshotRecoveryService.class);

    private final SnapshotRecoveryProperties properties;
    private final SnapshotLoader loader;
    private final SnapshotBackupStore backupStore;
    private final OffsetSeqArchiveService offsetSeqArchive;
    private final RecoveryState recoveryState;
    private final SeqQueueService seqQueueService;
    private final AccountSnapshotRecovery accountRecovery;
    private final OrderSnapshotRecovery orderRecovery;
    private final OrderInputOffsetAlignment orderInputOffsetAlignment;

    private final AtomicBoolean running = new AtomicBoolean();

    public SnapshotRecoveryService(
            SnapshotRecoveryProperties properties,
            SnapshotLoader loader,
            SnapshotBackupStore backupStore,
            OffsetSeqArchiveService offsetSeqArchive,
            RecoveryState recoveryState,
            SeqQueueService seqQueueService,
            AccountSnapshotRecovery accountRecovery,
            OrderSnapshotRecovery orderRecovery,
            OrderInputOffsetAlignment orderInputOffsetAlignment) {
        this.properties = properties;
        this.loader = loader;
        this.backupStore = backupStore;
        this.offsetSeqArchive = offsetSeqArchive;
        this.recoveryState = recoveryState;
        this.seqQueueService = seqQueueService;
        this.accountRecovery = accountRecovery;
        this.orderRecovery = orderRecovery;
        this.orderInputOffsetAlignment = orderInputOffsetAlignment;
    }

    /**
     * Spring SmartLifecycle 入口。
     *
     * <p>恢复关闭时直接返回，保持“空状态启动”的既有行为；恢复开启时同步阻塞到恢复完成，
     * 任何异常都向上抛出，让 Spring 启动失败。这样 consumer / committer 永远不会在
     * 未恢复或部分恢复的状态上启动。
     *
     * <p>{@link RecoveryState} 在恢复完成前保持 PENDING / RUNNING，HTTP 过滤器据此
     * 返回 503，避免外部读到恢复中的半状态。
     */
    @Override
    public void start() {
        if (!running.compareAndSet(false, true)) {
            return;
        }
        if (!properties.enabled()) {
            return;
        }
        // 回放第 1 步：关闭 account / order 的 freeze / freeze-ack / settle 队列开关，
        // 并清空崩溃前残留的队列消息；后续快照选择、加载与 WAL 回放都在队列关闭状态下进行。
        recoveryState.running("clearing queues");
        seqQueueService.clearQueues();
        recoveryState.running("selecting snapshot");
        try {
            RecoveryStatus status = recover();
            recoveryState.ready(status);
        } catch (RuntimeException e) {
            recoveryState.failed(e.getMessage());
            log.error("snapshot recovery failed; refusing to start consumers", e);
            throw e;
        }
    }

    /**
     * 执行一次完整恢复。
     *
     * <p>顺序是刻意安排的：
     * <ul>
     *   <li>先校验文件与拓扑、恢复内存，再动消费 offset：阶段失败时不会留下
     *       “offset 已改、状态没改”的组；</li>
     *   <li>最后写入 WAL 回放基线：phase 70 从快照水位 + 1 开始重放，避免把快照已覆盖
     *       的前缀再执行一遍。</li>
     * </ul>
     *
     * @return READY 状态；没有可用快照时返回空状态 READY
     */
    private RecoveryStatus recover() {
        String startedAt = Instant.now().toString();
        Selection selection = selectSnapshot();
        if (selection == null) {
            // 没有有效快照：保持既有“空状态启动”行为。
            return RecoveryStatus.initial("READY", true,
                    "no usable snapshot; starting with empty state");
        }

        // 1) 文件级校验：格式、校验和、账户/委托/订单簿结构与冻结不变量。
        recoveryState.running("loading snapshot " + selection.path());
        SnapshotLoader.LoadedSnapshot loaded = loader.load(selection.path());
        SnapshotPayload payload = loaded.payload();
        if (selection.record() != null) {
            // 文件可信后，再和 MySQL 元数据交叉校验，防止文件和记录不是同一次快照。
            validateMetadata(selection.record(), loaded);
        }

        // 2) 运行期拓扑校验：分区数、消费组必须与快照一致，否则输入记录无法定位。
        orderRecovery.validateTopology(payload.inputOffsets());

        // 3) 各模块恢复自己的内存状态。此时 consumer / committer 都还没启动，
        //    也没有 HTTP 请求能进入业务。
        recoveryState.running("restoring in-memory state");
        accountRecovery.restore(payload);
        orderRecovery.restore(payload);

        // 4) 对比快照 offset 与 broker committed offset：快照之前的输入不能重投，
        //    快照之后已提交的输入由序列号 WAL 回放补齐（phase 70）。
        recoveryState.running("aligning consumer offsets");
        int adjustedGroups = orderInputOffsetAlignment.align(payload.inputOffsets());

        // 5) 各模块 restore 时已把自己的快照水位写入模块私有回放基线（account /
        //    order 各自 AccountReplayBaseline / OrderReplayBaseline），phase 70 各
        //    模块从自己的 opSeq + 1 开始回放，不再从 0 全量加载。

        String message = "snapshot loaded: accountSeq=" + payload.accountSeq()
                + ", orderSeq=" + payload.orderSeq()
                + "; sequence WAL replay starts at +1"
                + ", adjustedGroups=" + adjustedGroups;
        return new RecoveryStatus("READY", true, selection.backupId(),
                selection.path().toString(), payload.createdAt(),
                payload.accountSeq(), payload.orderSeq(),
                payload.accounts().size(), payload.orderState().orders().size(),
                payload.books().size(),
                0L, 0L, 0L, 0L,
                adjustedGroups, startedAt, Instant.now().toString(), message);
    }

    // ------------------------------------------------------------------
    // 快照选择与元数据
    // ------------------------------------------------------------------

    /**
     * 选择要加载的快照。
     *
     * <p>选择规则：从 {@code tb_offset_seq} 读取 order / account 两行的最新
     * opSeq，取满足
     * {@code snapshot.account_seq <= account.op_seq} 且
     * {@code snapshot.order_seq <= order.op_seq} 的最新快照。这样快照切点不会晚于
     * 已归档的 opSeq 水位。
     *
     * <p>任一模块的 offset-seq 水位不存在（尚未消费 offset-seq）即视为没有有效
     * 快照：禁止退回最新快照，保持空状态启动，回放基线保持 0（WAL 从 0 全量回放）。
     *
     * <p>offset-seq 水位只说明消费归档过，不代表快照生成过；没有满足条件的最新
     * 快照同样视为没有有效快照，同样空状态启动。
     *
     * <p>选中记录在读取过程中消失属于元数据异常，由 {@link #missing(String)} 决定
     * 是失败还是空状态启动。
     */
    private Selection selectSnapshot() {
        OffsetSeqWatermarkView account = offsetSeqArchive.latest("account");
        OffsetSeqWatermarkView order = offsetSeqArchive.latest("order");
        if (account == null || order == null) {
            // 任一 offset-seq 水位缺失 = 没有有效快照。不退回最新快照，直接空状态
            // 启动：模块回放基线保持 0，phase 70 从 opSeq 0+1 起全量回放 WAL。
            log.warn("offset-seq watermark missing (account={}, order={}); starting with "
                    + "empty state and replaying the sequence WAL from the beginning",
                    account == null ? "absent" : account.opSeq(),
                    order == null ? "absent" : order.opSeq());
            return null;
        }
        long maxAccountSeq = account.opSeq();
        long maxOrderSeq = order.opSeq();
        SnapshotBackupRecord selected =
                backupStore.findLatestAtOrBefore(maxAccountSeq, maxOrderSeq);
        if (selected == null) {
            // 有 offset-seq 水位只说明 offset-seq 消费归档过，不代表快照生成过。
            // 没有满足条件的快照同样是「没有有效快照」，空状态启动。
            log.warn("no snapshot satisfies account_seq <= {} and order_seq <= {}; "
                    + "starting with empty state and replaying the sequence WAL from "
                    + "the beginning", maxAccountSeq, maxOrderSeq);
            return null;
        }
        SnapshotBackupDetail detail = backupStore.find(selected.id());
        if (detail == null) {
            return missing("snapshot backup id " + selected.id()
                    + " disappeared while loading");
        }

        SnapshotBackupRecord record = detail.backup();
        if (record.filePath() == null || record.filePath().isBlank()) {
            throw new SnapshotRecoveryException(
                    "snapshot backup " + record.id() + " has no file path");
        }
        return new Selection(Path.of(record.filePath()), record.id(), record);
    }

    /**
     * 没有可用快照时的处理策略。
     *
     * <p>默认 fail-if-missing=true：选中记录在读取过程中消失通常意味着路径/表/文件
     * 出了问题，直接失败。显式配置 false 时才退化为空状态启动。
     */
    private Selection missing(String reason) {
        if (properties.failIfMissing()) {
            throw new SnapshotRecoveryException(reason
                    + "; snapshot recovery is enabled with fail-if-missing=true");
        }
        log.warn("{}; starting with empty state", reason);
        return null;
    }

    /**
     * 交叉校验 MySQL 记录与快照文件内容。
     *
     * <p>文件本身已经通过 SHA-256 自校验，但 DB 记录可能指向另一份文件（手工替换、
     * 备份恢复错文件、目录被覆盖）。这里比对 checksum、seq 水位、各类数量、文件大小，
     * 避免“记录说 A 版本、实际加载 B 版本”。
     *
     * <p>instanceId 只告警不失败：单实例部署时实例名可能随重启变化，不影响状态语义。
     */
    private void validateMetadata(SnapshotBackupRecord record,
                                  SnapshotLoader.LoadedSnapshot loaded) {
        SnapshotPayload payload = loaded.payload();
        if (record.formatVersion() != loaded.file().formatVersion()) {
            throw new SnapshotRecoveryException("snapshot metadata formatVersion "
                    + record.formatVersion() + " does not match file "
                    + loaded.file().formatVersion());
        }
        if (record.checksum() != null
                && !record.checksum().equalsIgnoreCase(loaded.file().checksum())) {
            throw new SnapshotRecoveryException("snapshot metadata checksum does not match file "
                    + loaded.path());
        }
        if (record.accountSeq() != payload.accountSeq()
                || record.orderSeq() != payload.orderSeq()) {
            throw new SnapshotRecoveryException("snapshot metadata seq does not match payload: "
                    + "metadata accountSeq=" + record.accountSeq() + ", orderSeq="
                    + record.orderSeq() + "; payload accountSeq=" + payload.accountSeq()
                    + ", orderSeq=" + payload.orderSeq());
        }
        if (record.accountCount() != payload.accounts().size()
                || record.orderCount() != payload.orderState().orders().size()
                || record.bookCount() != payload.books().size()
                || record.offsetCount() != payload.inputOffsets().size()) {
            throw new SnapshotRecoveryException("snapshot metadata counts do not match payload");
        }
        if (record.fileSizeBytes() > 0) {
            try {
                long actual = Files.size(loaded.path());
                if (actual != record.fileSizeBytes()) {
                    throw new SnapshotRecoveryException("snapshot file size mismatch: metadata="
                            + record.fileSizeBytes() + ", actual=" + actual);
                }
            } catch (IOException e) {
                throw new SnapshotRecoveryException("failed to read snapshot file size for "
                        + loaded.path(), e);
            }
        }
        if (record.instanceId() != null && !record.instanceId().isBlank()
                && !record.instanceId().equals(payload.instanceId())) {
            log.warn("snapshot instanceId {} differs from snapshot payload {}; continuing",
                    record.instanceId(), payload.instanceId());
        }
    }

    @Override
    public void stop() {
        running.set(false);
    }

    @Override
    public boolean isRunning() {
        return running.get();
    }

    @Override
    public int getPhase() {
        // phase 顺序：KafkaTopicInitializer(0) → 本恢复(10) → committer(50) → consumer(100)。
        // 本阶段只加载快照；WAL 回放在 phase 70，consumer 必须在其完成后才启动。
        return 10;
    }

    private record Selection(Path path, long backupId, SnapshotBackupRecord record) {
    }
}
