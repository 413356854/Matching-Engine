package com.me.order.recovery;

import com.me.snapshot.SnapshotRecoveryException;
import com.me.snapshot.SnapshotRecoveryProperties;
import com.me.snapshot.dto.TopicPartitionOffset;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.ListOffsetsOptions;
import org.apache.kafka.clients.admin.ListOffsetsResult;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.IsolationLevel;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.GroupIdNotFoundException;
import org.apache.kafka.common.errors.GroupNotEmptyException;
import org.apache.kafka.common.errors.UnknownMemberIdException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Component;

/**
 * 委托模块的 Kafka 输入 offset 对齐：快照记录切点 S，broker committed offset 为 C。
 *
 * <p>快照状态已经包含切点之前处理过的所有记录，consumer 不能从早于 S 的位点重新
 * 消费；C 缺失或 C &lt; S 时把组位点显式抬到 S，C &gt;= S 时保持不动，[S, C) 由
 * phase 70 的序列号 WAL 回放补齐。
 */
@Component
@ConditionalOnProperty(name = "app.kafka.enabled", havingValue = "true", matchIfMissing = true)
public class OrderInputOffsetAlignment {

    private static final Logger log = LoggerFactory.getLogger(OrderInputOffsetAlignment.class);
    private static final long OFFSET_RETRY_DELAY_MS = 500L;

    private final AdminClient adminClient;
    private final SnapshotRecoveryProperties properties;

    public OrderInputOffsetAlignment(
            @Qualifier("snapshotAdminClient") AdminClient adminClient,
            SnapshotRecoveryProperties properties) {
        this.adminClient = adminClient;
        this.properties = properties;
    }

    /**
     * 对比快照 offset 与 broker committed offset 并写回必要的分区。
     *
     * <p>必须先恢复内存、再调用本方法：只有快照加载成功才允许改 offset，避免出现
     * 「位点已指向 S、内存却没恢复」的不一致状态。
     *
     * @return 实际写过 offset 的消费组数量
     */
    public int align(List<TopicPartitionOffset> inputOffsets) {
        Map<OffsetKey, Long> brokerOffsets = readBrokerOffsets(inputOffsets);
        validateInputLogBounds(inputOffsets, brokerOffsets);
        RecoveryOffsetPlan offsetPlan = RecoveryOffsetPlanner.plan(inputOffsets, brokerOffsets);
        logOffsetPlan(offsetPlan);
        return applyOffsetAdjustments(offsetPlan);
    }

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
     * <h2>GroupNotEmpty 重试</h2>
     * 进程刚崩溃重启时，旧进程的 consumer 成员可能还在 session timeout 内，
     * Kafka 不允许对非空组改 offset（GroupNotEmptyException / UnknownMemberIdException）。
     * 默认 offset-timeout-ms 60s 大于 session-timeout 45s，这里每隔 500ms 重试，
     * 等旧成员过期后完成写回。
     *
     * @return 实际写过 offset 的消费组数量
     */
    private int applyOffsetAdjustments(RecoveryOffsetPlan plan) {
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
}
