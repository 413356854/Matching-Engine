package com.me.snapshot.recovery;

import com.me.account.service.AccountOperationService;
import com.me.account.service.AccountSeqWatermarks;
import com.me.account.service.AccountService;
import com.me.admin.service.OffsetSeqArchiveService;
import com.me.admin.service.OffsetSeqWatermarkView;
import com.me.kafka.KafkaClientProperties;
import com.me.matching.service.MatchingEngine;
import com.me.order.service.OrderOperationService;
import com.me.order.service.OrderSeqWatermarks;
import com.me.order.service.OrderService;
import com.me.seq.service.SeqQueueService;
import com.me.snapshot.SnapshotBackupStore;
import com.me.snapshot.SnapshotLoader;
import com.me.snapshot.SnapshotRecoveryException;
import com.me.snapshot.SnapshotRecoveryProperties;
import com.me.snapshot.dto.AccountLinkSeqSnapshot;
import com.me.snapshot.dto.OrderLinkSeqSnapshot;
import com.me.snapshot.dto.SnapshotBackupDetail;
import com.me.snapshot.dto.SnapshotBackupRecord;
import com.me.snapshot.dto.SnapshotPayload;
import com.me.snapshot.dto.TopicPartitionOffset;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.ListOffsetsOptions;
import org.apache.kafka.clients.admin.ListOffsetsResult;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.IsolationLevel;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.GroupIdNotFoundException;
import org.apache.kafka.common.errors.GroupNotEmptyException;
import org.apache.kafka.common.errors.UnknownMemberIdException;
import org.apache.kafka.common.errors.UnknownTopicOrPartitionException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.SmartLifecycle;
import org.springframework.stereotype.Service;

/**
 * 启动恢复第一阶段：选择并加载快照、恢复内存、对齐消费 offset。
 *
 * <h2>整体流程</h2>
 * <ol>
 *   <li><b>关闭并清空队列</b>：先调用 {@code SeqQueueService.clearQueues()} 关闭
 *       account / order 的 freeze / freeze-ack / settle 队列开关并清空残留消息；</li>
 *   <li><b>选快照</b>：显式文件 / 指定 backup id / 按 {@code tb_offset_seq} 选择
 *       （{@code snapshot.account_seq <= account.op_seq} 且
 *       {@code snapshot.order_seq <= order.op_seq} 的最新一条）；</li>
 *   <li><b>读文件并校验</b>：格式版本、SHA-256、账户/委托/订单簿引用关系、冻结不变量；</li>
 *   <li><b>校验拓扑</b>：快照记录的 topic 分区数、消费组必须与当前配置一致；</li>
 *   <li><b>恢复内存</b>：账户、委托、订单簿、accountSeq/orderSeq 水位、链路序号；</li>
 *   <li><b>对齐消费 offset</b>：broker 位点低于快照切点时写回快照位点，
 *       否则保持 broker 位点；</li>
 *   <li><b>写入回放基线</b>：把 {@code accountSeq / orderSeq} 交给 phase 70 的
 *       序列号 WAL 回放作为起点（+1），不从 0 全量加载；</li>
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
    private static final long OFFSET_RETRY_DELAY_MS = 500L;

    private final SnapshotRecoveryProperties properties;
    private final SnapshotLoader loader;
    private final SnapshotBackupStore backupStore;
    private final AdminClient adminClient;
    private final KafkaClientProperties kafkaProperties;
    private final AccountService accountService;
    private final OrderService orderService;
    private final MatchingEngine matchingEngine;
    private final AccountOperationService accountOperationService;
    private final OrderOperationService orderOperationService;
    private final OrderSeqWatermarks orderSeqWatermarks;
    private final AccountSeqWatermarks accountSeqWatermarks;
    private final OffsetSeqArchiveService offsetSeqArchive;
    private final ReplayBaseline replayBaseline;
    private final RecoveryState recoveryState;
    private final SeqQueueService seqQueueService;

    private final AtomicBoolean running = new AtomicBoolean();

    public SnapshotRecoveryService(
            SnapshotRecoveryProperties properties,
            SnapshotLoader loader,
            SnapshotBackupStore backupStore,
            @Qualifier("snapshotAdminClient") AdminClient adminClient,
            KafkaClientProperties kafkaProperties,
            AccountService accountService,
            OrderService orderService,
            MatchingEngine matchingEngine,
            AccountOperationService accountOperationService,
            OrderOperationService orderOperationService,
            OrderSeqWatermarks orderSeqWatermarks,
            AccountSeqWatermarks accountSeqWatermarks,
            OffsetSeqArchiveService offsetSeqArchive,
            ReplayBaseline replayBaseline,
            RecoveryState recoveryState,
            SeqQueueService seqQueueService) {
        this.properties = properties;
        this.loader = loader;
        this.backupStore = backupStore;
        this.adminClient = adminClient;
        this.kafkaProperties = kafkaProperties;
        this.accountService = accountService;
        this.orderService = orderService;
        this.matchingEngine = matchingEngine;
        this.accountOperationService = accountOperationService;
        this.orderOperationService = orderOperationService;
        this.orderSeqWatermarks = orderSeqWatermarks;
        this.accountSeqWatermarks = accountSeqWatermarks;
        this.offsetSeqArchive = offsetSeqArchive;
        this.replayBaseline = replayBaseline;
        this.recoveryState = recoveryState;
        this.seqQueueService = seqQueueService;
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
     * @return READY 状态；没找到可用快照且 fail-if-missing=false 时返回空状态 READY
     */
    private RecoveryStatus recover() {
        String startedAt = Instant.now().toString();
        Selection selection = selectSnapshot();
        if (selection == null) {
            // 没找到快照且配置允许空启动：保持既有“空状态启动”行为。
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
        validateTopology(payload);

        // 3) 恢复内存。此时 consumer / committer 都还没启动，也没有 HTTP 请求能进入业务。
        recoveryState.running("restoring in-memory state");
        accountService.restoreAccounts(payload.accounts());
        orderService.restoreState(payload.orderState());
        matchingEngine.restore(payload.books());
        accountOperationService.restoreSeq(payload.accountSeq());
        orderOperationService.restoreSeq(payload.orderSeq());
        restoreLinkSeqs(payload);

        // 4) 对比快照 offset 与 broker committed offset：快照之前的输入不能重投，
        //    快照之后已提交的输入由序列号 WAL 回放补齐（phase 70）。
        recoveryState.running("aligning consumer offsets");
        Map<OffsetKey, Long> brokerOffsets = readBrokerOffsets(payload.inputOffsets());
        validateInputLogBounds(payload.inputOffsets(), brokerOffsets);
        RecoveryOffsetPlan offsetPlan = RecoveryOffsetPlanner.plan(
                payload.inputOffsets(), brokerOffsets);
        logOffsetPlan(offsetPlan);
        int adjustedGroups = applyOffsetAdjustments(offsetPlan);

        // 5) 快照水位就是 WAL 回放基线：phase 70 从 accountSeq+1 / orderSeq+1 开始，
        //    不再从 0 全量加载。必须在内存恢复完成后写入。
        replayBaseline.restore(payload.accountSeq(), payload.orderSeq(),
                selection.backupId() == null ? 0L : selection.backupId());

        // 6) 快照加载后 seq 计数器必须正好停在快照水位；WAL 回放由 phase 70 推进。
        if (orderOperationService.currentSeq() < payload.orderSeq()
                || accountOperationService.currentSeq() < payload.accountSeq()) {
            throw new SnapshotRecoveryException("snapshot load did not advance seq counters to "
                    + "the snapshot watermarks: orderSeq="
                    + orderOperationService.currentSeq() + " (snapshot "
                    + payload.orderSeq() + "), accountSeq="
                    + accountOperationService.currentSeq() + " (snapshot "
                    + payload.accountSeq() + ")");
        }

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
     * <p>优先级：显式文件 > 指定 backup id > 按 {@code tb_offset_seq} 选择。
     *
     * <p>默认选择规则：从 {@code tb_offset_seq} 读取 order / account 两行的最新
     * opSeq，取满足
     * {@code snapshot.account_seq <= account.op_seq} 且
     * {@code snapshot.order_seq <= order.op_seq} 的最新快照。这样快照切点不会晚于
     * 已归档的 opSeq 水位；缺哪一行就让对应模块不设上限。
     *
     * <p>表里两行都不存在（首次启动、尚未消费 offset-seq）时退回最新快照，兼容
     * 既有的「先建快照再开恢复」流程。
     *
     * <p>找不到时由 {@link #missing(String)} 决定是失败还是空状态启动。
     */
    private Selection selectSnapshot() {
        if (!properties.file().isBlank()) {
            Path path = Path.of(properties.file());
            return new Selection(path, null, null);
        }

        SnapshotBackupDetail detail;
        if (properties.backupId() > 0) {
            detail = backupStore.find(properties.backupId());
            if (detail == null) {
                return missing("snapshot backup id " + properties.backupId() + " was not found");
            }
        } else {
            OffsetSeqWatermarkView account = offsetSeqArchive.latest("account");
            OffsetSeqWatermarkView order = offsetSeqArchive.latest("order");
            SnapshotBackupRecord selected;
            if (account == null && order == null) {
                // 没有任何 offset-seq 水位：首次启动，退回最新快照。
                List<SnapshotBackupRecord> latest = backupStore.list(1);
                selected = latest.isEmpty() ? null : latest.get(0);
            } else {
                long maxAccountSeq = account == null ? Long.MAX_VALUE : account.opSeq();
                long maxOrderSeq = order == null ? Long.MAX_VALUE : order.opSeq();
                selected = backupStore.findLatestAtOrBefore(maxAccountSeq, maxOrderSeq);
                if (selected == null) {
                    return missing("no snapshot satisfies account_seq <= " + maxAccountSeq
                            + " and order_seq <= " + maxOrderSeq);
                }
            }
            if (selected == null) {
                return missing("snapshot_backup has no records");
            }
            detail = backupStore.find(selected.id());
            if (detail == null) {
                return missing("snapshot backup id " + selected.id()
                        + " disappeared while loading");
            }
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
     * <p>默认 fail-if-missing=true：开启恢复却找不到快照通常意味着路径/表/文件出了问题，
     * 继续空状态启动会让系统在丢失全部内存状态的情况下对外服务，因此直接失败。
     * 显式配置 false 时才退化为既有空状态启动。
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

    // ------------------------------------------------------------------
    // Kafka 拓扑校验
    // ------------------------------------------------------------------

    /**
     * 校验快照记录的 Kafka 拓扑与当前配置一致。
     *
     * <p>快照里的 offset 只在「同一个 topic、同一个分区数、同一个消费组」下有意义：
     * <ul>
     *   <li>消费组变了：offset 会被写到另一个组，原组继续按旧位点消费；</li>
     *   <li>分区数变了：快照没有新分区的 offset，恢复起点无法定义；</li>
     *   <li>topic 名变了：快照里的输入记录根本不在当前消费链路里。</li>
     * </ul>
     * 因此这里做严格相等校验，而不是尽量兼容。
     */
    private void validateTopology(SnapshotPayload payload) {
        List<ExpectedTarget> expected = expectedInputTargets();
        Set<String> expectedTopics = new HashSet<>();
        expected.forEach(target -> expectedTopics.add(target.topic()));

        Map<String, Integer> partitionCounts = describePartitionCounts(expectedTopics);
        validateInputOffsets(payload.inputOffsets(), expected, partitionCounts);
    }

    /** 把快照里的链路序号写回运行时计数器；必须在 consumer 启动前执行。 */
    private void restoreLinkSeqs(SnapshotPayload payload) {
        OrderLinkSeqSnapshot order = payload.orderLinkSeqs();
        orderSeqWatermarks.restoreSendFreezeSeq(order.sendFreezeSeq());
        orderSeqWatermarks.restoreRecvFreezeAckSeq(order.recvFreezeAckSeq());
        orderSeqWatermarks.restoreSendSettleSeq(order.sendSettleSeq());
        orderSeqWatermarks.restoreRecvSettleAckSeq(order.recvSettleAckSeq());

        AccountLinkSeqSnapshot account = payload.accountLinkSeqs();
        accountSeqWatermarks.restoreFlowId(account.flowId());
        accountSeqWatermarks.restoreRecvDepositSeq(account.recvDepositSeq());
        accountSeqWatermarks.restoreSendDepositResultSeq(account.sendDepositResultSeq());
        accountSeqWatermarks.restoreRecvFreezeSeq(account.recvFreezeSeq());
        accountSeqWatermarks.restoreSendFreezeAckSeq(account.sendFreezeAckSeq());
        accountSeqWatermarks.restoreRecvSettleSeq(account.recvSettleSeq());
        accountSeqWatermarks.restoreSendSettleAckSeq(account.sendSettleAckSeq());
    }

    /**
     * 委托模块的两条 Kafka 输入链路，以及它们与消费组的固定绑定。
     *
     * <p>账户的冻结 / 清算、委托的冻结回执都已走 Aeron，快照不再记录这些 Kafka offset；
     * 状态恢复依赖 {@code accountSeq / orderSeq} 与各自的链路水位。
     *
     * <p>顺序与 {@code SnapshotService.inputTargets} 保持一致；消费组名称来自
     * {@code app.kafka.groups}，必须与快照记录、Kafka 实际提交 offset 的组一致。
     */
    private List<ExpectedTarget> expectedInputTargets() {
        return List.of(
                new ExpectedTarget(topic("order-commands"), group("order")),
                new ExpectedTarget(topic("order-cancels"), group("order-cancel")));
    }

    /**
     * 读取 topic 分区数。
     *
     * <p>{@link com.me.kafka.KafkaTopicInitializer} 在 phase 0 异步建 topic，可能还没完成；
     * 恢复需要这些 topic，因此在 admin 超时内轮询等待 UnknownTopicOrPartition。
     */
    private Map<String, Integer> describePartitionCounts(Set<String> topics) {
        long deadline = System.nanoTime()
                + TimeUnit.MILLISECONDS.toNanos(properties.adminTimeoutMs());
        while (true) {
            try {
                Map<String, TopicDescription> descriptions = adminClient
                        .describeTopics(topics)
                        .allTopicNames()
                        .get(remainingMillis(deadline), TimeUnit.MILLISECONDS);
                Map<String, Integer> counts = new HashMap<>(descriptions.size() * 2);
                descriptions.forEach((topic, description) ->
                        counts.put(topic, description.partitions().size()));
                return counts;
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new SnapshotRecoveryException("interrupted while describing topics");
            } catch (ExecutionException e) {
                if (e.getCause() instanceof UnknownTopicOrPartitionException
                        && System.nanoTime() < deadline) {
                    log.error("snapshot recovery is waiting for topics to be created: {}",
                            e.getCause().getMessage());
                    sleep(OFFSET_RETRY_DELAY_MS);
                    continue;
                }
                throw new SnapshotRecoveryException(
                        "failed to describe snapshot topics: " + e.getCause(), e);
            } catch (TimeoutException e) {
                throw new SnapshotRecoveryException(
                        "timed out describing snapshot topics", e);
            }
        }
    }

    /**
     * 校验委托三条输入 topic 的每个分区都有恢复 offset，且没有多余 / 未知记录。
     *
     * <p>快照写入了每个分区的 committed offset S。恢复时：
     * <ul>
     *   <li>缺少某个分区：该分区从哪开始消费没有依据；</li>
     *   <li>多出未知 topic / 分区：快照与当前拓扑不一致；</li>
     *   <li>消费组不匹配：offset 会落到错误的组。</li>
     * </ul>
     * 因此要求「快照 offset 集合 == 当前 topic×分区集合」。
     */
    private void validateInputOffsets(List<TopicPartitionOffset> offsets,
                                      List<ExpectedTarget> expected,
                                      Map<String, Integer> partitionCounts) {
        Map<String, ExpectedTarget> byTopic = new HashMap<>();
        for (ExpectedTarget target : expected) {
            byTopic.put(target.topic(), target);
            int partitions = partitionCounts.getOrDefault(target.topic(), 0);
            if (partitions <= 0) {
                throw new SnapshotRecoveryException("snapshot input topic not found: "
                        + target.topic());
            }
        }

        Set<String> seen = new HashSet<>();
        for (TopicPartitionOffset offset : offsets) {
            ExpectedTarget target = byTopic.get(offset.topic());
            if (target == null) {
                throw new SnapshotRecoveryException("snapshot references unexpected input topic "
                        + offset.topic());
            }
            if (!target.group().equals(offset.group())) {
                throw new SnapshotRecoveryException("snapshot input topic " + offset.topic()
                        + " uses consumer group " + offset.group() + " but the running config "
                        + "expects " + target.group());
            }
            int partitions = partitionCounts.getOrDefault(offset.topic(), 0);
            if (offset.partition() >= partitions) {
                throw new SnapshotRecoveryException("snapshot input offset " + offset.topic()
                        + "/" + offset.partition() + " exceeds current partition count "
                        + partitions);
            }
            String key = offset.topic() + "|" + offset.group() + "|" + offset.partition();
            if (!seen.add(key)) {
                throw new SnapshotRecoveryException("duplicate snapshot input offset: " + key);
            }
        }

        for (ExpectedTarget target : expected) {
            int partitions = partitionCounts.get(target.topic());
            for (int partition = 0; partition < partitions; partition++) {
                String key = target.topic() + "|" + target.group() + "|" + partition;
                if (!seen.contains(key)) {
                    throw new SnapshotRecoveryException("snapshot is missing input offset "
                            + key);
                }
            }
        }
    }

    // ------------------------------------------------------------------
    // broker offset
    // ------------------------------------------------------------------

    /**
     * 读取委托两条输入链路当前在 broker 上的 committed offset C。
     *
     * <p>C 表示「该消费组最后确认处理到的下一条记录」。快照恢复用它决定是否需要
     * 把消费位点抬到快照切点 S：
     * C 缺失或 C &lt; S 时写回 S；C &gt;= S 时保持 broker 位点，消费从 C 继续。
     *
     * <p>这里不修改任何 offset，只读取；写回在
     * {@link #applyOffsetAdjustments(RecoveryOffsetPlan)} 里做。
     */
    private Map<OffsetKey, Long> readBrokerOffsets(List<TopicPartitionOffset> inputOffsets) {
        Map<String, Set<TopicPartition>> byGroup = new LinkedHashMap<>();
        for (TopicPartitionOffset offset : inputOffsets) {
            byGroup.computeIfAbsent(offset.group(), ignored -> new HashSet<>())
                    .add(new TopicPartition(offset.topic(), offset.partition()));
        }

        Map<OffsetKey, Long> brokerOffsets = new HashMap<>();
        for (Map.Entry<String, Set<TopicPartition>> entry : byGroup.entrySet()) {
            String group = entry.getKey();
            Map<TopicPartition, OffsetAndMetadata> committed;
            try {
                committed = adminClient.listConsumerGroupOffsets(group)
                        .partitionsToOffsetAndMetadata()
                        .get(properties.adminTimeoutMs(), TimeUnit.MILLISECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new SnapshotRecoveryException(
                        "interrupted while reading committed offsets for group " + group);
            } catch (ExecutionException e) {
                if (e.getCause() instanceof GroupIdNotFoundException) {
                    committed = Map.of();
                } else {
                    throw new SnapshotRecoveryException(
                            "failed to read committed offsets for group " + group
                                    + ": " + e.getCause(), e);
                }
            } catch (TimeoutException e) {
                throw new SnapshotRecoveryException(
                        "timed out reading committed offsets for group " + group);
            }

            for (TopicPartition partition : entry.getValue()) {
                OffsetAndMetadata offset = committed.get(partition);
                if (offset != null) {
                    brokerOffsets.put(new OffsetKey(
                            group, partition.topic(), partition.partition()), offset.offset());
                }
            }
        }
        return brokerOffsets;
    }

    /**
     * 快照 offset / broker committed offset 不能越过输入 topic 的 log end。
     *
     * <p>S 或 C 超出 logEnd 说明日志被截断，或加载了别的集群 / 别的实例的快照；继续
     * 配置会让 consumer 按 auto.offset.reset 从头消费，污染内存状态。
     *
     * <p>快照之后的输入由序列号 WAL 回放补齐，不再依赖 Kafka 尾部记录，因此不再检查
     * S 之后的数据是否被 retention 删除。
     */
    private void validateInputLogBounds(List<TopicPartitionOffset> inputOffsets,
                                        Map<OffsetKey, Long> brokerOffsets) {
        Map<TopicPartition, Long> ends = readInputLogEndOffsets(inputOffsets);

        for (TopicPartitionOffset offset : inputOffsets) {
            TopicPartition partition = new TopicPartition(offset.topic(), offset.partition());
            Long end = ends.get(partition);
            if (end == null) {
                throw new SnapshotRecoveryException(
                        "missing log end for input partition " + partition);
            }
            if (offset.nextOffset() > end) {
                throw new SnapshotRecoveryException("snapshot input offset "
                        + offset.nextOffset() + " for " + partition
                        + " is beyond the current log end " + end
                        + "; input data was truncated or the snapshot belongs to another cluster");
            }
            Long broker = brokerOffsets.get(
                    new OffsetKey(offset.group(), offset.topic(), offset.partition()));
            if (broker != null && broker > end) {
                throw new SnapshotRecoveryException("committed offset " + broker + " for "
                        + partition + " is beyond the current log end " + end);
            }
        }
    }

    /**
     * 批量读取输入 topic 的 read_committed LSO，排除尚未提交的事务记录，
     * 与 consumer 实际能看到的数据范围一致。
     */
    private Map<TopicPartition, Long> readInputLogEndOffsets(
            List<TopicPartitionOffset> inputOffsets) {
        Map<TopicPartition, OffsetSpec> request = new LinkedHashMap<>();
        for (TopicPartitionOffset offset : inputOffsets) {
            request.put(new TopicPartition(offset.topic(), offset.partition()),
                    OffsetSpec.latest());
        }
        try {
            Map<TopicPartition, ListOffsetsResult.ListOffsetsResultInfo> infos =
                    adminClient.listOffsets(request,
                                    new ListOffsetsOptions(IsolationLevel.READ_COMMITTED))
                            .all()
                            .get(properties.adminTimeoutMs(), TimeUnit.MILLISECONDS);
            Map<TopicPartition, Long> offsets = new LinkedHashMap<>();
            infos.forEach((partition, info) -> offsets.put(partition, info.offset()));
            return offsets;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new SnapshotRecoveryException(
                    "interrupted while reading input topic log bounds");
        } catch (ExecutionException | TimeoutException e) {
            throw new SnapshotRecoveryException(
                    "failed to read input topic log bounds: " + e, e);
        }
    }

    /**
     * 把需要修正的消费组 offset 写回快照位点。
     *
     * <h2>为什么需要写 offset</h2>
     * 快照状态已经包含「快照切点之前处理过的所有记录」。如果 broker 上的 committed
     * offset C 缺失或落后于快照 offset S，正常 consumer 会从 C（或 earliest）重新消费，
     * 把快照已经包含的记录再执行一遍，直接造成重复扣款 / 重复冻结。因此这类分区必须
     * 把组位点显式抬到 S（{@link RecoveryOffsetPlan.Action#SET}）。
     *
     * <h2>为什么大多数情况不写</h2>
     * 正常崩溃场景是 C &gt;= S：快照之后的输入由 phase 70 的 seq WAL 回放补齐，
     * consumer 直接从 C 继续即可（{@link RecoveryOffsetPlan.Action#KEEP}）。此时
     * 不调用 {@code alterConsumerGroupOffsets}，避免启动期与旧组成员 / 组协调器交互，
     * 也避免任何不必要的位点移动。
     *
     * <h2>为什么放在内存恢复之后</h2>
     * 只有快照加载成功才允许改 offset。否则会出现「位点已指向 S、内存却没恢复」的
     * 不一致状态。恢复失败时进程直接启动失败，不会带着被改过的 offset 对外服务。
     *
     * <h2>为什么按消费组分批</h2>
     * Admin API 以 group 为单位提交 offset。一个组通常对应一条输入链路（topic），
     * 这里按 group 聚合后一次提交，减少启动时的 admin 往返。
     *
     * <h2>GroupNotEmpty 重试</h2>
     * 进程刚崩溃重启时，旧进程的 consumer 成员可能还在 session timeout 内，
     * Kafka 不允许对非空组改 offset（GroupNotEmptyException）。默认 offset-timeout-ms
     * 60s 大于 session-timeout 45s，这里每隔 500ms 重试，等旧成员过期后完成写回。
     *
     * <p>本方法只处理 {@link RecoveryOffsetPlan#adjustments()}（Action=SET 的分区），
     * KEEP 分区不产生任何写操作。恢复本身是幂等的：重复执行会基于同样的 S/C 重新计算
     * 计划；第一次写回成功后，后续恢复会看到 C == S 而走 KEEP。
     *
     * @return 实际写过 offset 的消费组数量
     */
    private int applyOffsetAdjustments(RecoveryOffsetPlan plan) {
        // 只聚合 Action=SET 的分区；KEEP 分区保持 broker 位点不变。
        Map<String, Map<TopicPartition, OffsetAndMetadata>> byGroup = new LinkedHashMap<>();
        for (RecoveryOffsetPlan.PartitionPlan partition : plan.adjustments()) {
            byGroup.computeIfAbsent(partition.group(), ignored -> new LinkedHashMap<>())
                    .put(new TopicPartition(partition.topic(), partition.partition()),
                            new OffsetAndMetadata(partition.resumeOffset()));
        }
        if (byGroup.isEmpty()) {
            return 0;
        }

        long deadline = System.nanoTime()
                + TimeUnit.MILLISECONDS.toNanos(properties.offsetTimeoutMs());
        for (Map.Entry<String, Map<TopicPartition, OffsetAndMetadata>> entry
                : byGroup.entrySet()) {
            String group = entry.getKey();
            while (true) {
                try {
                    adminClient.alterConsumerGroupOffsets(group, entry.getValue())
                            .all()
                            .get(remainingMillis(deadline), TimeUnit.MILLISECONDS);
                    break;
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new SnapshotRecoveryException(
                            "interrupted while resetting offsets for group " + group);
                } catch (ExecutionException e) {
                    boolean memberStillActive =
                            e.getCause() instanceof GroupNotEmptyException
                                    || e.getCause() instanceof UnknownMemberIdException;
                    if (memberStillActive && System.nanoTime() < deadline) {
                        // 旧进程被强杀时成员不会发 LeaveGroup，session timeout 前组仍非空。
                        // 对非空组做 admin offset 提交时 Kafka 4.4 返回 UnknownMemberId
                        // （memberId="" 不在成员列表），部分路径返回 GroupNotEmpty；
                        // 两者都等组变 Empty 后重试。
                        log.error("consumer group {} still has active members; retrying offset "
                                + "reset", group);
                        sleep(OFFSET_RETRY_DELAY_MS);
                        continue;
                    }
                    throw new SnapshotRecoveryException(
                            "failed to reset offsets for group " + group + ": " + e.getCause(),
                            e);
                } catch (TimeoutException e) {
                    throw new SnapshotRecoveryException(
                            "timed out resetting offsets for group " + group, e);
                }
            }
        }
        return byGroup.size();
    }

    /**
     * 记录本次恢复的 offset 计划摘要。
     *
     * <p>快照之后的输入由序列号 WAL 回放补齐；这里的 offset 计划只决定哪些分区的
     * 消费位点需要抬到快照切点。
     */
    private void logOffsetPlan(RecoveryOffsetPlan plan) {
        long committedAfterSnapshot = 0;
        for (RecoveryOffsetPlan.PartitionPlan partition : plan.partitions()) {
            if (partition.brokerOffset() != null
                    && partition.brokerOffset() > partition.snapshotOffset()) {
                committedAfterSnapshot++;
            }
        }
        log.debug("snapshot recovery offset plan: partitions={}, committedAfterSnapshot={}",
                plan.partitions().size(), committedAfterSnapshot);
    }

    // ------------------------------------------------------------------
    // 辅助
    // ------------------------------------------------------------------

    private String topic(String key) {
        String topic = kafkaProperties.topics().get(key);
        if (topic == null || topic.isBlank()) {
            throw new SnapshotRecoveryException("missing app.kafka.topics." + key);
        }
        return topic;
    }

    private String group(String key) {
        String group = kafkaProperties.groups().get(key);
        if (group == null || group.isBlank()) {
            throw new SnapshotRecoveryException("missing app.kafka.groups." + key);
        }
        return group;
    }

    private static long remainingMillis(long deadlineNanos) {
        long remaining = TimeUnit.NANOSECONDS.toMillis(deadlineNanos - System.nanoTime());
        if (remaining <= 0) {
            throw new SnapshotRecoveryException("snapshot offset reset timed out");
        }
        return remaining;
    }

    private static void sleep(long millis) {
        try {
            Thread.sleep(millis);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new SnapshotRecoveryException(
                    "interrupted while waiting for consumer group members to expire");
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

    private record ExpectedTarget(String topic, String group) {
    }

    private record Selection(Path path, Long backupId, SnapshotBackupRecord record) {
    }
}
