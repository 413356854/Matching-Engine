package com.me.snapshot.recovery;

import com.me.snapshot.SnapshotRecoveryException;
import com.me.snapshot.dto.TopicPartitionOffset;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * 根据快照 offset 与 broker committed offset，推导恢复后的消费起点。
 *
 * <p>快照之后的输入由序列号 WAL 回放补齐，不再依赖 Kafka offset-seq 映射，因此这里
 * 只需要保证「消费位点不能退到快照之前」：
 * <ul>
 *   <li>broker offset 缺失或小于快照 offset：快照状态已经包含这些记录，必须把组位点
 *       写回快照 offset，不能重投；</li>
 *   <li>broker offset 大于等于快照 offset：保持 broker 位点，consumer 从 C 继续。
 *       [S, C) 之间的状态由 WAL 回放补齐。</li>
 * </ul>
 */
public final class RecoveryOffsetPlanner {

    private RecoveryOffsetPlanner() {
    }

    /**
     * 为每个输入分区推导恢复后的消费位点。
     *
     * @param inputOffsets 快照记录的逐分区消费位点 S（下一条待消费记录）
     * @param brokerOffsets {group, topic, partition} → broker committed offset C；
     *                      缺失表示组没有提交过记录
     */
    public static RecoveryOffsetPlan plan(
            List<TopicPartitionOffset> inputOffsets,
            Map<OffsetKey, Long> brokerOffsets) {
        if (inputOffsets == null || inputOffsets.isEmpty()) {
            throw new SnapshotRecoveryException("snapshot has no input offsets");
        }

        Map<String, String> groupByTopic = new HashMap<>();
        Map<OffsetKey, TopicPartitionOffset> byKey = new HashMap<>();
        for (TopicPartitionOffset offset : inputOffsets) {
            String previous = groupByTopic.putIfAbsent(offset.topic(), offset.group());
            if (previous != null && !previous.equals(offset.group())) {
                throw new SnapshotRecoveryException("input topic " + offset.topic()
                        + " is recorded with multiple consumer groups: "
                        + previous + ", " + offset.group());
            }
            OffsetKey key = new OffsetKey(offset.group(), offset.topic(), offset.partition());
            if (byKey.putIfAbsent(key, offset) != null) {
                throw new SnapshotRecoveryException("duplicate snapshot input offset: " + key);
            }
        }

        List<RecoveryOffsetPlan.PartitionPlan> plans = new ArrayList<>(inputOffsets.size());
        for (TopicPartitionOffset offset : inputOffsets) {
            OffsetKey key = new OffsetKey(offset.group(), offset.topic(), offset.partition());
            long snapshotOffset = offset.nextOffset();
            Long brokerOffset = brokerOffsets.get(key);
            RecoveryOffsetPlan.Action action;
            long resumeOffset;
            if (brokerOffset == null || brokerOffset < snapshotOffset) {
                action = RecoveryOffsetPlan.Action.SET;
                resumeOffset = snapshotOffset;
            } else {
                action = RecoveryOffsetPlan.Action.KEEP;
                resumeOffset = brokerOffset;
            }
            plans.add(new RecoveryOffsetPlan.PartitionPlan(
                    offset.topic(), offset.group(), offset.partition(), snapshotOffset,
                    brokerOffset, resumeOffset, action));
        }

        plans.sort(Comparator.comparing(RecoveryOffsetPlan.PartitionPlan::topic)
                .thenComparing(RecoveryOffsetPlan.PartitionPlan::group)
                .thenComparingInt(RecoveryOffsetPlan.PartitionPlan::partition));
        return new RecoveryOffsetPlan(plans);
    }
}
