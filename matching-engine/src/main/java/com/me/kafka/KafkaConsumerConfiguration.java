package com.me.kafka;

import com.me.account.dto.AccountOffsetSeqBatch;
import com.me.admin.mq.FundsFlowConsumer;
import com.me.admin.mq.OffsetSeqConsumer;
import com.me.admin.mq.OrderHistoryConsumer;
import com.me.admin.mq.UserTradeConsumer;
import com.me.marketdata.mq.MarketDataListener;
import com.me.order.dto.OrderOffsetSeqBatch;
import com.me.order.mq.OrderCancelListener;
import com.me.order.mq.OrderCommandListener;
import com.me.shared.event.FundsFlowBatch;
import com.me.shared.event.MatchPairBatch;
import com.me.shared.order.OrderCancelBatch;
import com.me.shared.order.OrderCommandBatch;
import com.me.shared.order.OrderHistoryBatch;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/**
 * 八条消费链路的 runner 装配：topic / group / 目标类型 / 处理函数。
 *
 * <p>topic 与 group 名称必须与 {@code app.kafka.topics} / {@code app.kafka.groups} 保持一致
 * （loadtest 和已有消费组 offset 都依赖它们）。
 *
 * <p><b>并发</b>：{@code app.kafka.consumer.concurrency.<stage>} 决定该 stage 起几个
 * consumer（默认 1）。多个 consumer 属于同一 group，Kafka 按分区分配，因此并发上限是
 * topic 的分区数；同一 key 始终由同一个 consumer 处理，key 内的顺序不变。
 * {@code order-command}、{@code order-cancel} 都按 symbol 分区，可以按分区并行；
 * 同一 symbol 仍在单分区内按序处理。
 *
 * <p><b>poll 条数</b>：剩余的 Kafka 输入 / 输出 topic 都是批量消息，一条 record 内含
 * {@code msgList}，使用更小的 {@code batch-max-poll-records}，避免一次 poll 把过多
 * 元素带进同一个事务。
 *
 * <p><b>诊断</b>：{@code app.kafka.disabled-consumers} 是逗号分隔的 stage 列表，
 * 命中的 stage 不创建 runner，用于逐段压测定位吞吐拐点。stage 名称与 bean 中的
 * {@code order-command} / {@code order-cancel} 等一致。
 *
 * <p><b>失败策略</b>：{@code app.kafka.fatal-exempt-stages} 是逗号分隔的 stage 列表，
 * 默认 {@code funds-flow,order-history,user-trade,order-offset-seq,account-offset-seq}。
 * 这些审计 / 投影 stage 失败时只退避重试同一批输入，不置全局 fatal，交易 consumer
 * 继续运行；重试预算耗尽后只停本 stage 的 runner。其余 stage（含 marketdata）
 * 失败仍按全局 fatal 处理。
 * 有状态 stage 不允许出现在豁免列表里，配置错误会在 runner 构造时 fail-fast。
 *
 * <p>账户的输入全部走 Aeron（冻结 / 清算 / admin 充提），不再消费 Kafka；其
 * offset-seq 输出记录 {@code accountSeq + linkSeq}，Kafka 位置留白。委托的 Kafka
 * 输入（order-command / order-cancel）使用 {@code order-committer}。队列满时 runner
 * 阻塞在入队，形成背压。
 *
 * <p>offset-seq 两条链路是 admin 审计水位：每个 poll 批次最多取
 * {@code offset-seq.max-poll-records} 条、fetch 最多等
 * {@code offset-seq.fetch-max-wait-ms}，consumer 只把批次最后一条有效记录写入 MySQL
 * {@code tb_offset_seq}。
 */
@Configuration
@ConditionalOnProperty(name = "app.kafka.enabled", havingValue = "true", matchIfMissing = true)
public class KafkaConsumerConfiguration {

    private final Set<String> disabledStages;
    private final Set<String> fatalExemptStages;
    private final int fundsFlowMaxPollRecords;
    private final int fundsFlowFetchMaxWaitMs;
    private final int fundsFlowCombineTargetRecords;
    private final int fundsFlowCombineMaxWaitMs;
    private final int offsetSeqMaxPollRecords;
    private final int offsetSeqFetchMaxWaitMs;
    private final FatalState fatalState;
    private final ModuleCommitPipeline orderCommitPipeline;

    @Autowired
    public KafkaConsumerConfiguration(
            @Value("${app.kafka.disabled-consumers:}") String disabledConsumers,
            @Value("${app.kafka.fatal-exempt-stages:funds-flow,order-history,user-trade,"
                    + "order-offset-seq,account-offset-seq}")
            String fatalExemptStages,
            @Value("${app.kafka.consumer.funds-flow.max-poll-records:100}")
            int fundsFlowMaxPollRecords,
            @Value("${app.kafka.consumer.funds-flow.fetch-max-wait-ms:200}")
            int fundsFlowFetchMaxWaitMs,
            @Value("${app.kafka.consumer.funds-flow.combine-target-records:24}")
            int fundsFlowCombineTargetRecords,
            @Value("${app.kafka.consumer.funds-flow.combine-max-wait-ms:1000}")
            int fundsFlowCombineMaxWaitMs,
            @Value("${app.kafka.consumer.offset-seq.max-poll-records:1000}")
            int offsetSeqMaxPollRecords,
            @Value("${app.kafka.consumer.offset-seq.fetch-max-wait-ms:1000}")
            int offsetSeqFetchMaxWaitMs,
            FatalState fatalState,
            @Qualifier("orderCommitPipeline") ModuleCommitPipeline orderCommitPipeline) {
        this.disabledStages = Arrays.stream(disabledConsumers.split(","))
                .map(String::trim)
                .filter(stage -> !stage.isEmpty())
                .collect(Collectors.toUnmodifiableSet());
        this.fatalExemptStages = Arrays.stream(fatalExemptStages.split(","))
                .map(String::trim)
                .filter(stage -> !stage.isEmpty())
                .collect(Collectors.toUnmodifiableSet());
        this.fundsFlowMaxPollRecords = Math.max(1, fundsFlowMaxPollRecords);
        this.fundsFlowFetchMaxWaitMs = Math.max(0, fundsFlowFetchMaxWaitMs);
        this.fundsFlowCombineTargetRecords = Math.max(0, fundsFlowCombineTargetRecords);
        this.fundsFlowCombineMaxWaitMs = Math.max(0, fundsFlowCombineMaxWaitMs);
        this.offsetSeqMaxPollRecords = Math.max(1, offsetSeqMaxPollRecords);
        this.offsetSeqFetchMaxWaitMs = Math.max(0, offsetSeqFetchMaxWaitMs);
        this.fatalState = fatalState;
        this.orderCommitPipeline = orderCommitPipeline;
    }

    @Bean
    public KafkaConsumerRunners kafkaConsumerRunners(
            KafkaClientProperties properties,
            KafkaClientFactory clientFactory,
            OrderCommandListener orderCommandListener,
            OrderCancelListener orderCancelListener,
            MarketDataListener marketDataListener,
            FundsFlowConsumer fundsFlowConsumer,
            OrderHistoryConsumer orderHistoryConsumer,
            UserTradeConsumer userTradeConsumer,
            OffsetSeqConsumer offsetSeqConsumer) {
        List<KafkaConsumerRunner<?>> all = new ArrayList<>();

        // 下单入口已改为批量消息：每条 record 是一个 OrderCommandBatch（≤2000 条命令），
        // 使用 batch-max-poll-records，避免一个事务处理过多元素。批次业务由
        // OrderOperationService 全局锁串行，批内顺序执行（线程池并发收益为负，
        // 已移除 orderOperationExecutor）。
        all.addAll(createRunners(properties, clientFactory,
                "order-command", "order-commands", "order",
                OrderCommandBatch.class, true, orderCommandListener::onCommand));

        // 撤单链路与下单链路一致：批量消息按 symbol 分区，同一 symbol 的撤单由单 consumer
        // 按序处理；批内撤单交给线程池并发查询 / 更新委托，批次业务同样在全局锁内串行。
        all.addAll(createRunners(properties, clientFactory,
                "order-cancel", "order-cancels", "order-cancel",
                OrderCancelBatch.class, true, orderCancelListener::onCancel));

        // 撮合对 topic 有两个独立消费组：行情模块聚合 K 线，admin 归档用户成交记录。
        all.addAll(createRunners(properties, clientFactory,
                "marketdata", "match-pair", "marketdata",
                MatchPairBatch.class, true,
                (records, output) -> marketDataListener.onMatchPair(records)));

        all.addAll(createRunners(properties, clientFactory,
                "user-trade", "match-pair", "user-trade",
                MatchPairBatch.class, true, (records, output) -> userTradeConsumer.onMatchPair(records)));

        all.addAll(createRunners(properties, clientFactory,
                "funds-flow", "funds-flow", "admin",
                FundsFlowBatch.class, true, (records, output) -> fundsFlowConsumer.onFundsFlow(records)));

        // 委托历史按 symbol 分区：8 个 consumer 并行归档 QuestDB，同一 symbol 由单 consumer
        // 串行处理。历史事件由委托模块在撤单 / 成交清算的同一 Kafka 事务内产出。
        all.addAll(createRunners(properties, clientFactory,
                "order-history", "order-history", "order-history",
                OrderHistoryBatch.class, true, (records, output) -> orderHistoryConsumer.onOrderHistory(records)));

        // offset-seq 审计水位：单 consumer 顺序消费固定 key=batch 的分区；每个 poll
        // 批次最多 1000 条 / fetch 最多等 1000ms，consumer 只把最后一条写入 MySQL。
        all.addAll(createRunners(properties, clientFactory,
                "order-offset-seq", "order-offset-seq", "order-offset-seq",
                OrderOffsetSeqBatch.class, true,
                (records, output) -> offsetSeqConsumer.onOrderOffsetSeq(records),
                offsetSeqMaxPollRecords, offsetSeqFetchMaxWaitMs));
        all.addAll(createRunners(properties, clientFactory,
                "account-offset-seq", "account-offset-seq", "account-offset-seq",
                AccountOffsetSeqBatch.class, true,
                (records, output) -> offsetSeqConsumer.onAccountOffsetSeq(records),
                offsetSeqMaxPollRecords, offsetSeqFetchMaxWaitMs));

        return new KafkaConsumerRunners(all);
    }

    private <T> List<KafkaConsumerRunner<T>> createRunners(
            KafkaClientProperties properties,
            KafkaClientFactory clientFactory,
            String stage,
            String topicKey,
            String groupKey,
            Class<T> type,
            boolean batchTopic,
            KafkaBatchProcessor<T> processor) {
        return createRunners(properties, clientFactory, stage, topicKey, groupKey, type,
                batchTopic, processor, 0, 0);
    }

    /**
     * 创建某条链路的 runner；{@code maxPollRecordsOverride} / {@code fetchMaxWaitMsOverride}
     * 大于 0 时覆盖该 stage 的 poll 参数（offset-seq 水位归档使用）。
     */
    private <T> List<KafkaConsumerRunner<T>> createRunners(
            KafkaClientProperties properties,
            KafkaClientFactory clientFactory,
            String stage,
            String topicKey,
            String groupKey,
            Class<T> type,
            boolean batchTopic,
            KafkaBatchProcessor<T> processor,
            int maxPollRecordsOverride,
            int fetchMaxWaitMsOverride) {
        if (disabledStages.contains(stage)) {
            return List.of();
        }
        int concurrency = properties.consumer().concurrencyFor(stage);
        // funds-flow 写 QuestDB 的固定开销按批发生：拉大 poll 批次、延长 fetch 等待，
        // 让一次 poll 带更多 record，配合归档端的分块摊薄 QWP ack 与 commit。
        boolean fundsFlow = "funds-flow".equals(stage);
        int maxPollRecords = maxPollRecordsOverride > 0
                ? maxPollRecordsOverride
                : fundsFlow
                        ? fundsFlowMaxPollRecords
                        : properties.consumer().maxPollRecordsFor(batchTopic);
        int fetchMaxWaitMs = fetchMaxWaitMsOverride > 0
                ? fetchMaxWaitMsOverride
                : fundsFlow
                        ? fundsFlowFetchMaxWaitMs
                        : properties.consumer().fetchMaxWaitMs();
        // funds-flow 把多个 poll 合成一个处理批次（约 13 万行）：凑出多个 12k 行分块，
        // 在同一 QWP Sender 上多帧在途（不等服务端 ack），整批写完只 commitSync 一次。
        int combineTargetRecords = fundsFlow ? fundsFlowCombineTargetRecords : 0;
        int combineMaxWaitMs = fundsFlow ? fundsFlowCombineMaxWaitMs : 0;
        // QuestDB 归档等非交易投影失败不能停掉撮合链路：这些 stage 只在本地退避重试，
        // 预算耗尽后停本 stage。有状态 stage 的 commitPipeline 非空，runner 构造时会
        // 拒绝 LOCAL_RETRY，配置错误启动即失败。
        KafkaConsumerRunner.FailurePolicy failurePolicy = fatalExemptStages.contains(stage)
                ? KafkaConsumerRunner.FailurePolicy.LOCAL_RETRY
                : KafkaConsumerRunner.FailurePolicy.GLOBAL_FATAL;
        List<KafkaConsumerRunner<T>> runners = new ArrayList<>(concurrency);
        for (int index = 0; index < concurrency; index++) {
            // name 必须唯一：它进入 client.id，同 stage 的多个 runner 不能重名。
            String name = concurrency == 1 ? stage : stage + "-" + index;
            runners.add(new KafkaConsumerRunner<>(name,
                    properties.topics().get(topicKey),
                    properties.groups().get(groupKey),
                    type, processor, properties, clientFactory, fatalState,
                    commitPipelineFor(stage), maxPollRecords, fetchMaxWaitMs, failurePolicy,
                    stage, combineTargetRecords, combineMaxWaitMs));
        }
        return runners;
    }

    /**
     * 有状态 stage 使用的模块提交管线；审计 / 投影 stage 不修改委托状态，返回 null。
     *
     * <p>委托的下单 / 撤单共用一条 FIFO 队列和一个 committer，保证跨链路提交顺序与
     * seq 顺序一致。
     */
    private ModuleCommitPipeline commitPipelineFor(String stage) {
        return switch (stage) {
            case "order-command", "order-cancel" -> orderCommitPipeline;
            default -> null;
        };
    }
}
