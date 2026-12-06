package com.me.kafka;

import com.me.account.mq.aeron.AccountQueueGate;
import com.me.admin.service.OffsetSeqArchiveService;
import com.me.admin.service.OffsetSeqWatermarkView;
import com.me.aeron.SeqWatermarkClient;
import com.me.metrics.QueueBacklogStats;
import com.me.order.mq.aeron.OrderQueueGate;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/**
 * 委托 / 账户两个模块的 FIFO 提交管线装配。
 *
 * <p>每个模块一个 {@link ModuleCommitPipeline}：独立的 ArrayBlockingQueue 和唯一的
 * committer 线程；批次锁仍由 OperationService 持有，pipeline 不再接触模块锁。队列容量与单批合并包数可配置：
 * {@code app.kafka.commit.queue-capacity}（默认 32）、
 * {@code app.kafka.commit.max-packages-per-transaction}（默认 2）。
 *
 * <p>管线实现 {@link org.springframework.context.SmartLifecycle}，phase=50，早于
 * {@link KafkaConsumerManager}（phase=100）启动、晚于它停止。
 */
@Configuration
@ConditionalOnProperty(name = "app.kafka.enabled", havingValue = "true", matchIfMissing = true)
public class CommitPipelineConfiguration {

    /** 水位查询入口；两个 committer 共用，比较与重试在各自 committer 线程内完成。 */
    @Bean
    public DurabilityGateService durabilityGateService(SeqWatermarkClient seqWatermarkClient) {
        return new DurabilityGateService(seqWatermarkClient);
    }

    @Bean
    public ModuleCommitPipeline orderCommitPipeline(
            KafkaClientFactory clientFactory,
            FatalState fatalState,
            DurabilityGateService durabilityGateService,
            QueueBacklogStats queues,
            OrderQueueGate orderQueueGate,
            OffsetSeqArchiveService offsetSeqArchive,
            @Value("${app.kafka.commit.queue-capacity:32}") int queueCapacity,
            @Value("${app.kafka.commit.max-packages-per-transaction:2}")
            int maxPackagesPerTransaction) {
        return new ModuleCommitPipeline("order-committer", clientFactory, fatalState,
                queueCapacity, maxPackagesPerTransaction, durabilityGateService, queues,
                orderQueueGate::isReady, () -> archivedOpSeq(offsetSeqArchive, "order"));
    }

    @Bean
    public ModuleCommitPipeline accountCommitPipeline(
            KafkaClientFactory clientFactory,
            FatalState fatalState,
            DurabilityGateService durabilityGateService,
            QueueBacklogStats queues,
            AccountQueueGate accountQueueGate,
            OffsetSeqArchiveService offsetSeqArchive,
            @Value("${app.kafka.commit.queue-capacity:32}") int queueCapacity,
            @Value("${app.kafka.commit.max-packages-per-transaction:2}")
            int maxPackagesPerTransaction) {
        return new ModuleCommitPipeline("account-committer", clientFactory, fatalState,
                queueCapacity, maxPackagesPerTransaction, durabilityGateService, queues,
                accountQueueGate::isReady, () -> archivedOpSeq(offsetSeqArchive, "account"));
    }

    /**
     * 读取 {@code tb_offset_seq} 中一个模块已归档的 {@code op_seq}。
     *
     * <p>没有记录（首次启动 / 尚未消费过 offset-seq）返回 0，表示不过滤任何回放输出。
     * admin consumer 在回放之后的 phase 100 才启动，恢复期内该值稳定。
     */
    private static long archivedOpSeq(OffsetSeqArchiveService archive, String module) {
        OffsetSeqWatermarkView watermark = archive.latest(module);
        return watermark == null ? 0L : watermark.opSeq();
    }
}
