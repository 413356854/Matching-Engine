package com.me.admin.service;

import com.me.admin.vo.AdminQueueBacklogView;
import jakarta.annotation.PreDestroy;
import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.stream.Collectors;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.ListOffsetsResult;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

/**
 * 委托命令 topic（{@code me.order.commands-batch}）的未消费记录数。
 *
 * <p>按消费组 {@code order-command-consumer} 的已提交 offset 计算：
 * {@code Σ(分区 latest offset − 分区已提交 offset)}。已提交 offset 与「已消费」
 * 不完全等价——consumer 处理完一批才提交，所以数值是偏保守的上界。
 *
 * <p>与 {@code QueueBacklogStats} 一样不启动后台线程：监控页每次调用
 * {@code GET /api/v1/admin/queues}（默认 5s）时才查询一次；结果缓存
 * {@link #CACHE_TTL_MS}，多个页面同时打开时共用同一次 Kafka Admin 查询。
 * 峰值 / 峰值时间只记录被调用时刻观察到的最大值，进程重启清零。
 *
 * <p>Kafka 不可达、topic 尚未创建或应用禁用 Kafka 时返回 {@code connected=false}，
 * 不抛异常、不刷日志，避免监控接口把 5s 轮询变成错误日志。
 */
@Component
public class OrderCommandLagService {

    /** 队列明细中的类型标记（前端按 kafka 渲染成 Kafka 类型）。 */
    private static final String KIND = "kafka";
    private static final String UNIT = "items";
    /** 单次 Admin 查询的本地等待上限；Kafka 不可达时避免监控请求长时间挂住。 */
    private static final long QUERY_TIMEOUT_MS = 3_000L;
    /** 同一次采样结果的有效期，供多个监控页面共用。 */
    private static final long CACHE_TTL_MS = 1_000L;

    private final String topic;
    private final String group;
    private final AdminClient adminClient;

    private long peakDepth;
    private long peakAtMillis;
    private long cachedAtMillis = -1L;
    private AdminQueueBacklogView cached;

    public OrderCommandLagService(
            @Value("${app.kafka.enabled:true}") boolean enabled,
            @Value("${app.kafka.bootstrap-servers}") String bootstrapServers,
            @Value("${app.kafka.instance-id:1}") String instanceId,
            @Value("${app.kafka.topics.order-commands}") String topic,
            @Value("${app.kafka.groups.order}") String group) {
        this.topic = topic;
        this.group = group;
        if (enabled && topic != null && !topic.isBlank() && group != null && !group.isBlank()) {
            Map<String, Object> config = new HashMap<>();
            config.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
            config.put(AdminClientConfig.CLIENT_ID_CONFIG, "admin-order-command-lag-" + instanceId);
            config.put(AdminClientConfig.REQUEST_TIMEOUT_MS_CONFIG, 3_000);
            config.put(AdminClientConfig.DEFAULT_API_TIMEOUT_MS_CONFIG, 5_000);
            this.adminClient = AdminClient.create(config);
        } else {
            this.adminClient = null;
        }
    }

    /** 是否启用 Kafka lag 采样；{@code app.kafka.enabled=false} 时不并入队列明细。 */
    public boolean enabled() {
        return adminClient != null;
    }

    /**
     * 采样一次委托命令 topic 的未消费数；队列名使用实际 topic 名。
     *
     * @return 一条可直接并入队列明细的视图；查询失败时 {@code connected=false}
     */
    public synchronized AdminQueueBacklogView view() {
        long nowMillis = System.currentTimeMillis();
        if (cached != null && nowMillis - cachedAtMillis < CACHE_TTL_MS) {
            return cached;
        }
        cached = query(nowMillis);
        cachedAtMillis = nowMillis;
        return cached;
    }

    private AdminQueueBacklogView query(long nowMillis) {
        if (adminClient == null) {
            return unavailable(nowMillis);
        }
        try {
            Set<TopicPartition> partitions = adminClient.describeTopics(List.of(topic))
                    .allTopicNames()
                    .get(QUERY_TIMEOUT_MS, TimeUnit.MILLISECONDS)
                    .get(topic)
                    .partitions()
                    .stream()
                    .map(partition -> new TopicPartition(topic, partition.partition()))
                    .collect(Collectors.toSet());
            Map<TopicPartition, OffsetSpec> latestSpecs = new HashMap<>();
            for (TopicPartition partition : partitions) {
                latestSpecs.put(partition, OffsetSpec.latest());
            }
            Map<TopicPartition, ListOffsetsResult.ListOffsetsResultInfo> latest =
                    adminClient.listOffsets(latestSpecs)
                            .all()
                            .get(QUERY_TIMEOUT_MS, TimeUnit.MILLISECONDS);
            // 组历史提交可能包含已退役 topic，按当前 topic 的分区过滤后求和。
            Map<TopicPartition, OffsetAndMetadata> committed =
                    adminClient.listConsumerGroupOffsets(group)
                            .partitionsToOffsetAndMetadata()
                            .get(QUERY_TIMEOUT_MS, TimeUnit.MILLISECONDS);
            long latestOffset = 0L;
            long committedOffset = 0L;
            for (TopicPartition partition : partitions) {
                long latestPosition = latest.get(partition).offset();
                OffsetAndMetadata offset = committed.get(partition);
                long consumed = offset == null ? 0L : offset.offset();
                latestOffset += latestPosition;
                committedOffset += Math.max(0L, Math.min(consumed, latestPosition));
            }
            long depth = Math.max(0L, latestOffset - committedOffset);
            if (depth > peakDepth) {
                peakDepth = depth;
                peakAtMillis = nowMillis;
            }
            return new AdminQueueBacklogView(topic, KIND, UNIT, depth, -1L,
                    peakDepth, peakAtMillis, true, nowMillis);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return unavailable(nowMillis);
        } catch (ExecutionException | TimeoutException | RuntimeException e) {
            // Kafka 不可达 / topic 未创建 / 组不存在：本次标记未连接，下个周期重试。
            return unavailable(nowMillis);
        }
    }

    private AdminQueueBacklogView unavailable(long nowMillis) {
        return new AdminQueueBacklogView(topic, KIND, UNIT, 0L, -1L,
                peakDepth, peakAtMillis, false, nowMillis);
    }

    @PreDestroy
    public void close() {
        if (adminClient != null) {
            adminClient.close(Duration.ofMillis(500));
        }
    }
}
