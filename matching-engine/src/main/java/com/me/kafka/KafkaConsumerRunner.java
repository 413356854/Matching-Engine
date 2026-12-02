package com.me.kafka;

import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import org.apache.kafka.clients.consumer.ConsumerGroupMetadata;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.InterruptException;
import org.apache.kafka.common.errors.WakeupException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * 一条消费链路的裸 kafka-clients 运行循环。
 *
 * <p>Kafka 事务已全部移除：输出 send + 确认，输入 offset 只做诊断性 commitSync。
 * {@link FailurePolicy#GLOBAL_FATAL} 的 stage 任何失败都不做整批重试，也不在本进程
 * 重建 client：失败批次可能已经修改内存状态，重试会在脏状态上重复执行；后续由外部
 * 监控重启整个进程来丢弃内存状态。
 *
 * <p><b>有状态 stage</b>：service impl 在自己的模块锁内完成业务、分配 seq，
 * 输出写入 runner 显式创建的 {@link BatchOutput}，再封装成 {@link SendPackage} 放入
 * 模块 FIFO 队列；队列满时阻塞入队，不拒绝。入队后 runner 立即 poll 下一批，
 * <b>不等待</b> committer 发送；committer 单线程按入队顺序 send（不等待 broker ack），保证发送顺序
 * == seq 顺序，下一批业务可以和上一批的 Kafka 发送重叠执行。
 *
 * <p><b>审计 / 投影 stage</b>：由本 runner 自己创建 producer，处理完一批后
 * {@code send + flush}，再按诊断水位 {@code commitSync} 输入 offset。
 *
 * <p><b>失败策略</b>由 {@link FailurePolicy} 决定：
 * <ul>
 *   <li>{@link FailurePolicy#GLOBAL_FATAL}：有状态交易 / 账户链路和 marketdata。失败批次
 *       可能已经修改内存状态，不能在本进程重试；置全局 fatal 后停下，等待外部重启。</li>
 *   <li>{@link FailurePolicy#LOCAL_RETRY}：QuestDB 归档等非交易投影（funds-flow /
 *       order-history / user-trade）。失败只指数退避重试同一批输入，不置全局 fatal，
 *       交易 / 账户 consumer 继续运行；重试预算耗尽后只停本 runner（offset 未提交，
 *       重启后重投），绝不停掉撮合链路。</li>
 * </ul>
 */
public final class KafkaConsumerRunner<T> implements Runnable {

    private static final Logger log = LoggerFactory.getLogger(KafkaConsumerRunner.class);

    /**
     * LOCAL_RETRY 的单个批次重试预算上限；必须明显小于 {@code max.poll.interval.ms}，
     * 因为重试期间不会 poll（只由客户端心跳线程维持存活）。
     */
    private static final long LOCAL_RETRY_MAX_BUDGET_MS = 300_000L;

    /** 单次退避上限。 */
    private static final long LOCAL_RETRY_MAX_BACKOFF_MS = 30_000L;

    /** 重试预算与 max.poll.interval 之间保留的余量。 */
    private static final long LOCAL_RETRY_BUDGET_MARGIN_MS = 30_000L;

    /** 消费失败策略。 */
    public enum FailurePolicy {
        /** 停掉全部 consumer，等待进程重启。用于有状态交易 / 账户链路。 */
        GLOBAL_FATAL,
        /** 只影响本 runner：退避重试，预算耗尽后停止本 runner，交易链路继续运行。 */
        LOCAL_RETRY
    }

    private final String name;
    private final String topic;
    private final String group;
    private final Class<T> type;
    private final KafkaBatchProcessor<T> processor;
    private final KafkaClientProperties properties;
    private final KafkaClientFactory clientFactory;
    private final FatalState fatalState;
    /**
     * 有状态 stage 的模块提交管线；审计 stage 为 null。
     *
     * <p>管线持有 FIFO 提交队列；service 在模块锁内完成业务并入队，runner 不等待提交结果。
     */
    private final ModuleCommitPipeline commitPipeline;
    private final int maxPollRecords;
    private final int fetchMaxWaitMs;
    /**
     * funds-flow 合并 poll 的目标 record 数；<=1 或 {@link #combineMaxWaitMs}<=0 时不合并。
     *
     * <p>把多个 poll 合成一个处理批次，才能凑出多个 {@code INSERT_BATCH_SIZE} 行 QWP
     * 分块并在同一 Sender 上流水线发送；Kafka offset 仍只在整批写完后提交一次。
     */
    private final int combineTargetRecords;
    private final int combineMaxWaitMs;
    private final FailurePolicy failurePolicy;
    /** stage 名称（order-command / account-command / ...）。 */
    private final String stage;
    /** 上次成功 commitSync 的诊断 offset；只在本 runner 的消费线程访问。 */
    private final Map<TopicPartition, Long> lastCommittedOffsets = new HashMap<>();
    private final AtomicBoolean running = new AtomicBoolean(true);

    private volatile KafkaConsumer<String, T> consumer;
    private volatile KafkaProducer<String, Object> producer;

    public KafkaConsumerRunner(String name,
                               String topic,
                               String group,
                               Class<T> type,
                               KafkaBatchProcessor<T> processor,
                               KafkaClientProperties properties,
                               KafkaClientFactory clientFactory,
                               FatalState fatalState,
                               ModuleCommitPipeline commitPipeline) {
        this(name, topic, group, type, processor, properties, clientFactory, fatalState,
                commitPipeline, properties.consumer().maxPollRecords(),
                properties.consumer().fetchMaxWaitMs());
    }

    public KafkaConsumerRunner(String name,
                               String topic,
                               String group,
                               Class<T> type,
                               KafkaBatchProcessor<T> processor,
                               KafkaClientProperties properties,
                               KafkaClientFactory clientFactory,
                               FatalState fatalState,
                               ModuleCommitPipeline commitPipeline,
                               int maxPollRecords) {
        this(name, topic, group, type, processor, properties, clientFactory, fatalState,
                commitPipeline, maxPollRecords, properties.consumer().fetchMaxWaitMs());
    }

    public KafkaConsumerRunner(String name,
                               String topic,
                               String group,
                               Class<T> type,
                               KafkaBatchProcessor<T> processor,
                               KafkaClientProperties properties,
                               KafkaClientFactory clientFactory,
                               FatalState fatalState,
                               ModuleCommitPipeline commitPipeline,
                               int maxPollRecords,
                               int fetchMaxWaitMs) {
        this(name, topic, group, type, processor, properties, clientFactory, fatalState,
                commitPipeline, maxPollRecords, fetchMaxWaitMs, FailurePolicy.GLOBAL_FATAL);
    }

    public KafkaConsumerRunner(String name,
                               String topic,
                               String group,
                               Class<T> type,
                               KafkaBatchProcessor<T> processor,
                               KafkaClientProperties properties,
                               KafkaClientFactory clientFactory,
                               FatalState fatalState,
                               ModuleCommitPipeline commitPipeline,
                               int maxPollRecords,
                               int fetchMaxWaitMs,
                               FailurePolicy failurePolicy) {
        this(name, topic, group, type, processor, properties, clientFactory, fatalState,
                commitPipeline, maxPollRecords, fetchMaxWaitMs, failurePolicy, null, 0, 0);
    }

    public KafkaConsumerRunner(String name,
                               String topic,
                               String group,
                               Class<T> type,
                               KafkaBatchProcessor<T> processor,
                               KafkaClientProperties properties,
                               KafkaClientFactory clientFactory,
                               FatalState fatalState,
                               ModuleCommitPipeline commitPipeline,
                               int maxPollRecords,
                               int fetchMaxWaitMs,
                               FailurePolicy failurePolicy,
                               String stage) {
        this(name, topic, group, type, processor, properties, clientFactory, fatalState,
                commitPipeline, maxPollRecords, fetchMaxWaitMs, failurePolicy, stage,
                0, 0);
    }

    public KafkaConsumerRunner(String name,
                               String topic,
                               String group,
                               Class<T> type,
                               KafkaBatchProcessor<T> processor,
                               KafkaClientProperties properties,
                               KafkaClientFactory clientFactory,
                               FatalState fatalState,
                               ModuleCommitPipeline commitPipeline,
                               int maxPollRecords,
                               int fetchMaxWaitMs,
                               FailurePolicy failurePolicy,
                               String stage,
                               int combineTargetRecords,
                               int combineMaxWaitMs) {
        if (failurePolicy == null) {
            throw new IllegalArgumentException("failurePolicy is required: " + name);
        }
        if (failurePolicy == FailurePolicy.LOCAL_RETRY && commitPipeline != null) {
            // 有状态 stage 的失败批次可能已经改了内存，不能在本进程整批重试；
            // 配置错误在这里 fail-fast，避免把交易链路误配成 LOCAL_RETRY。
            throw new IllegalArgumentException(
                    "LOCAL_RETRY requires an audit stage without commit pipeline: " + name);
        }
        this.name = name;
        this.topic = topic;
        this.group = group;
        this.type = type;
        this.processor = processor;
        this.properties = properties;
        this.clientFactory = clientFactory;
        this.fatalState = fatalState;
        this.commitPipeline = commitPipeline;
        this.maxPollRecords = maxPollRecords;
        this.fetchMaxWaitMs = fetchMaxWaitMs;
        this.failurePolicy = failurePolicy;
        this.stage = stage;
        this.combineTargetRecords = Math.max(0, combineTargetRecords);
        this.combineMaxWaitMs = Math.max(0, combineMaxWaitMs);
    }

    /** 测试用：直接注入已创建的 client，跳过 {@link #initialize()}。 */
    KafkaConsumerRunner(String name,
                        String topic,
                        String group,
                        Class<T> type,
                        KafkaBatchProcessor<T> processor,
                        KafkaClientProperties properties,
                        KafkaClientFactory clientFactory,
                        FatalState fatalState,
                        ModuleCommitPipeline commitPipeline,
                        KafkaConsumer<String, T> consumer,
                        KafkaProducer<String, Object> producer) {
        this(name, topic, group, type, processor, properties, clientFactory, fatalState,
                commitPipeline, consumer, producer, FailurePolicy.GLOBAL_FATAL);
    }

    /** 测试用：直接注入 client 并指定失败策略。 */
    KafkaConsumerRunner(String name,
                        String topic,
                        String group,
                        Class<T> type,
                        KafkaBatchProcessor<T> processor,
                        KafkaClientProperties properties,
                        KafkaClientFactory clientFactory,
                        FatalState fatalState,
                        ModuleCommitPipeline commitPipeline,
                        KafkaConsumer<String, T> consumer,
                        KafkaProducer<String, Object> producer,
                        FailurePolicy failurePolicy) {
        this(name, topic, group, type, processor, properties, clientFactory, fatalState,
                commitPipeline, properties.consumer().maxPollRecords(),
                properties.consumer().fetchMaxWaitMs(), failurePolicy);
        this.consumer = consumer;
        this.producer = producer;
    }

    @Override
    public void run() {
        try {
            while (running.get() && !Thread.currentThread().isInterrupted()) {
                try {
                    if (!initialize()) {
                        return;
                    }
                    consume();
                } catch (WakeupException e) {
                    if (!running.get()) {
                        return;
                    }
                    if (failurePolicy == FailurePolicy.GLOBAL_FATAL) {
                        fatalState.markFatal(name, e);
                        throw e;
                    }
                    if (fatalState.isFatal()) {
                        return;
                    }
                    log.error("[{}] audit stage consumer woken unexpectedly; engine continues, "
                            + "restarting consumer after {}ms", name,
                            properties.retryBackoffMs(), e);
                    closeClients();
                    if (!sleepBeforeRetry(properties.retryBackoffMs())) {
                        return;
                    }
                } catch (InterruptException e) {
                    Thread.currentThread().interrupt();
                    return;
                } catch (RuntimeException e) {
                    if (failurePolicy == FailurePolicy.GLOBAL_FATAL) {
                        /*
                         * 不在本进程重试或重建 client：失败批次可能已经修改了内存状态，
                         * 重试会在脏状态上重复执行。这里进入全局 fatal：停止全部 consumer，
                         * HTTP 入口返回 503，进程等待外部监控重启，用重启丢弃内存状态。
                         * 监控接入前，fatal 只体现在日志和 503 上，进程不会自动退出。
                         */
                        fatalState.markFatal(name, e);
                        throw e;
                    }
                    if (fatalState.isFatal()) {
                        // 其他 stage 已置全局 fatal；本 runner 会被 stopAllRunners 停止。
                        return;
                    }
                    // 非交易投影（QuestDB 归档等）：只影响本 stage，交易链路继续运行。
                    // 未提交的 offset 保留在 Kafka；重试/重启后按 at-least-once 重新消费。
                    log.error("[{}] audit stage consumer failed; engine continues, restarting "
                            + "consumer after {}ms", name, properties.retryBackoffMs(), e);
                    closeClients();
                    if (!sleepBeforeRetry(properties.retryBackoffMs())) {
                        return;
                    }
                }
            }
        } finally {
            closeClients();
        }
    }

    /** runner 名称；用于日志、线程命名以及 client.id 的唯一性。 */
    public String name() {
        return name;
    }

    /** 本 runner 使用的 {@code max.poll.records}；批量 topic 小于全局值。 */
    int maxPollRecords() {
        return maxPollRecords;
    }

    /** 请求停止；只唤醒 poll，处理中的批次会自然完成或 abort。 */
    public void stop() {
        running.set(false);
        KafkaConsumer<String, T> currentConsumer = consumer;
        if (currentConsumer != null) {
            try {
                currentConsumer.wakeup();
            } catch (RuntimeException ignored) {
                // 唤醒失败不影响停止流程
            }
        }
    }

    public boolean isRunning() {
        return running.get();
    }

    private boolean initialize() {
        try {
            KafkaConsumer<String, T> newConsumer = clientFactory.createConsumer(
                    name, group, type, maxPollRecords, fetchMaxWaitMs);
            consumer = newConsumer;
            if (commitPipeline == null) {
                // 审计 / 投影 stage 自己创建 producer；有状态 stage 的输出走模块 committer。
                producer = clientFactory.createIdempotentProducer("runner-" + name, 0);
            }
            newConsumer.subscribe(List.of(topic), new KafkaRebalanceListener(newConsumer));
            return true;
        } catch (WakeupException e) {
            if (!running.get()) {
                return false;
            }
            throw e;
        } catch (InterruptException e) {
            Thread.currentThread().interrupt();
            return false;
        }
    }

    private void consume() {
        while (running.get() && !Thread.currentThread().isInterrupted()) {
            PolledBatch<T> current = pollBatch(properties.pollTimeoutMs());
            if (current != null) {
                ConsumerRecords<String, T> batch =
                        combineTargetRecords > 1 && combineMaxWaitMs > 0
                                ? combinePolls(current.records())
                                : current.records();
                processBatch(batch);
            } else {
                // P5：空闲 poll 也把最新 published 水位诊断提交，避免最后一批 offset 悬空。
                commitPublishedOffsets();
            }
        }
    }

    /**
     * 只对 funds-flow 启用：继续 poll 直到凑到 {@link #combineTargetRecords} 条 record
     * 或超过 {@link #combineMaxWaitMs}，把多个 poll 合成一个处理批次。
     *
     * <p>合成批次后 {@code FundsFlowConsumer} 才能切出多个 {@code INSERT_BATCH_SIZE} 行
     * 分块，在同一 Sender 上连续 append + flush 多帧；写入不等 QuestDB ack，runner 在
     * 方法返回后即 commitSync（offset 与写入进度的对账后续单独实现）。
     * 合成的 record 按分区保持原顺序，{@link #offsets(ConsumerRecords)} 取每分区最后一条。
     */
    private ConsumerRecords<String, T> combinePolls(ConsumerRecords<String, T> first) {
        if (first.count() >= combineTargetRecords) {
            return first;
        }
        Map<TopicPartition, List<ConsumerRecord<String, T>>> byPartition = new LinkedHashMap<>();
        first.forEach(record -> byPartition
                .computeIfAbsent(new TopicPartition(record.topic(), record.partition()),
                        ignored -> new ArrayList<>())
                .add(record));
        int count = first.count();
        long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(combineMaxWaitMs);
        while (count < combineTargetRecords
                && running.get()
                && !Thread.currentThread().isInterrupted()) {
            long remainingMs = TimeUnit.NANOSECONDS.toMillis(deadline - System.nanoTime());
            if (remainingMs <= 0L) {
                break;
            }
            PolledBatch<T> next = pollBatch(Math.max(1L, Math.min(fetchMaxWaitMs, remainingMs)));
            if (next == null) {
                break;
            }
            next.records().forEach(record -> byPartition
                    .computeIfAbsent(new TopicPartition(record.topic(), record.partition()),
                            ignored -> new ArrayList<>())
                    .add(record));
            count += next.records().count();
        }
        return new ConsumerRecords<>(byPartition);
    }

    /**
     * 一次普通 poll；返回 null 表示本批为空。
     */
    private PolledBatch<T> pollBatch(long timeoutMs) {
        ConsumerRecords<String, T> records = consumer.poll(Duration.ofMillis(timeoutMs));
        return records.isEmpty() ? null : new PolledBatch<>(records);
    }

    /**
     * 处理一个 poll 批次。
     *
     * <p>有状态 stage 走 {@link #processStatefulBatch}：service impl 在自己的
     * accountLock / orderLock 内处理、发布并 {@code output.enqueue()} 入队，runner
     * 入队后立即 poll 下一批；审计 / 投影 stage 走 {@link #processDirect}，
     * send + flush 后诊断提交输入 offset。{@link FailurePolicy#LOCAL_RETRY} 的投影 stage 失败时在本进程
     * 重试同一批输入，不进入全局 fatal。
     */
    void processBatch(ConsumerRecords<String, T> records) {
        if (fatalState.isFatal()) {
            throw new IllegalStateException("[" + name + "] engine is fatal; refusing new batch");
        }
        if (commitPipeline != null) {
            processStatefulBatch(records);
            return;
        }
        if ("funds-flow".equals(stage)) {
            if (failurePolicy == FailurePolicy.GLOBAL_FATAL) {
                processDirect(records);
            } else {
                processDirectWithRetry(records);
            }
            return;
        }
        if (failurePolicy == FailurePolicy.GLOBAL_FATAL) {
            processDirect(records);
            return;
        }
        processDirectWithRetry(records);
    }

    /**
     * 有状态 stage：service impl 在自己的 accountLock / orderLock 内完成业务、分配 seq、
     * 发布输出并调用 {@code output.enqueue()}；runner 不持有模块锁，也不等待提交结果，
     * 入队后立即回去 poll 下一批。
     *
     * <p>队列顺序由 service 的批次锁保证；在途窗口只由队列长度控制；队列满时 service
     * 在锁内阻塞在 {@code queue.put}，形成背压。commit 失败进入 fatal，由外部重启处理。
     */
    private void processStatefulBatch(ConsumerRecords<String, T> records) {
        if (!running.get() || Thread.currentThread().isInterrupted()) {
            return;
        }
        if (fatalState.isFatal()) {
            throw new IllegalStateException(
                    "[" + name + "] engine is fatal; refusing batch");
        }
        ConsumerGroupMetadata batchGroupMetadata = consumer.groupMetadata();

        // 输出缓冲由 runner 显式创建，沿 listener → service → publisher 传递；
        // service 在锁内发布完输出后调用 output.enqueue()，直接路由到 queue.put。
        BatchOutput output = BatchOutput.capture(
                name, offsets(records), batchGroupMetadata, commitPipeline);
        try {
            processor.process(toList(records), output);
            commitPublishedOffsets();
        } catch (RuntimeException e) {
            if (!running.get()) {
                // 正常停机期间 committer 已停止；offset 未提交，重启后重新消费。
                return;
            }
            // service 已在持锁状态下标记 fatal；这里兜底（幂等）。
            fatalState.markFatal(name, e);
            throw e;
        }
    }

    /**
     * P5：Kafka committed offset 只做诊断。按 pipeline 已成功发送的 published 水位，
     * 提交本 consumer 已分配分区的 offset。
     *
     * <p>提交失败只记 warn，不影响主链路；恢复权威是序列号模块 WAL + 快照，不是这个 offset。
     */
    private void commitPublishedOffsets() {
        if (commitPipeline == null || consumer == null) {
            return;
        }
        Map<TopicPartition, Long> published = commitPipeline.publishedOffsets();
        if (published.isEmpty()) {
            return;
        }
        Map<TopicPartition, OffsetAndMetadata> toCommit = new HashMap<>();
        for (TopicPartition topicPartition : consumer.assignment()) {
            Long offset = published.get(topicPartition);
            Long committed = lastCommittedOffsets.get(topicPartition);
            if (offset != null && (committed == null || offset > committed)) {
                toCommit.put(topicPartition, new OffsetAndMetadata(offset));
            }
        }
        if (toCommit.isEmpty()) {
            // 空闲 poll 或 committer 尚未推进 published 水位：没有新 offset 可提交，
            // 避免每个 poll 都做一次无意义的 commitSync 网络往返。
            return;
        }
        try {
            consumer.commitSync(toCommit);
            toCommit.forEach((topicPartition, offsetAndMetadata) ->
                    lastCommittedOffsets.put(topicPartition, offsetAndMetadata.offset()));
        } catch (RuntimeException e) {
            log.warn("[{}] diagnostic offset commit failed: {}", name, e.getMessage());
        }
    }

    /**
     * 审计 / 投影 stage：单 runner 直接 send + flush，处理完诊断提交输入 offset。
     * 输出缓冲使用直连模式，记录会立即写入 producer。
     */
    private void processDirect(ConsumerRecords<String, T> records) {
        processDirect(records, failurePolicy == FailurePolicy.GLOBAL_FATAL);
    }

    /**
     * @param fatalOnFailure 失败时是否置全局 fatal；{@link FailurePolicy#LOCAL_RETRY}
     *                       的投影 stage 传 {@code false}，由调用方退避重试。
     */
    private void processDirect(ConsumerRecords<String, T> records,
                                      boolean fatalOnFailure) {
        // 非事务：send + flush，再诊断提交输入 offset；失败由 failurePolicy 处理。
        try {
            BatchOutput output = BatchOutput.direct(producer);
            processor.process(toList(records), output);
            producer.flush();
            if (fatalState.isFatal()) {
                throw new IllegalStateException(
                        "[" + name + "] engine is fatal; refusing offset commit");
            }
            consumer.commitSync(offsets(records));
        } catch (RuntimeException e) {
            if (fatalOnFailure) {
                fatalState.markFatal(name, e);
            }
            throw e;
        }
    }

    /**
     * 非交易投影（QuestDB 归档等）的批次处理：失败只指数退避重试同一批
     * 输入；不置全局 fatal，交易 / 账户 consumer 继续运行。
     *
     * <p>重试期间不 poll，因此重试预算必须小于 {@code max.poll.interval.ms}。预算耗尽后只停
     * 本 runner（offset 未提交，重启后按 at-least-once 重投），绝不停掉撮合链路。
     */
    private void processDirectWithRetry(ConsumerRecords<String, T> records) {
        long backoff = Math.max(1L, properties.retryBackoffMs());
        long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(retryBudgetMs());
        while (running.get() && !Thread.currentThread().isInterrupted()) {
            if (fatalState.isFatal()) {
                // 其他 stage 已让引擎进入 fatal：本 runner 会由 stopAllRunners 停止。
                return;
            }
            try {
                processDirect(records, false);
                return;
            } catch (RuntimeException e) {
                if (!running.get() || Thread.currentThread().isInterrupted()) {
                    return;
                }
                if (fatalState.isFatal()) {
                    return;
                }
                if (System.nanoTime() >= deadline) {
                    log.error("[{}] audit stage retry budget exhausted; stopping this consumer "
                            + "only (engine keeps running, restart after the sink recovers): "
                            + "topic={}, records={}", name, topic, records.count(), e);
                    running.set(false);
                    return;
                }
                log.error("[{}] audit stage batch failed; engine continues, retrying in {}ms: "
                        + "topic={}, records={}", name, backoff, topic, records.count(), e);
                if (!sleepBeforeRetry(backoff)) {
                    return;
                }
                backoff = Math.min(backoff * 2, LOCAL_RETRY_MAX_BACKOFF_MS);
            }
        }
    }

    /**
     * 重试预算：明显小于 {@code max.poll.interval.ms}（重试期间不 poll），
     * 且不超过 {@link #LOCAL_RETRY_MAX_BUDGET_MS}。
     */
    private long retryBudgetMs() {
        long budget = properties.consumer().maxPollIntervalMs() - LOCAL_RETRY_BUDGET_MARGIN_MS;
        return Math.max(1_000L, Math.min(LOCAL_RETRY_MAX_BUDGET_MS, budget));
    }

    /**
     * 可中断的分段休眠；返回 false 表示收到停止 / 中断，调用方应退出。
     */
    private boolean sleepBeforeRetry(long millis) {
        long remaining = Math.max(1L, millis);
        while (remaining > 0) {
            if (!running.get() || Thread.currentThread().isInterrupted()) {
                return false;
            }
            long slice = Math.min(200L, remaining);
            try {
                Thread.sleep(slice);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return false;
            }
            remaining -= slice;
        }
        return running.get() && !Thread.currentThread().isInterrupted();
    }

    private List<ConsumerRecord<String, T>> toList(ConsumerRecords<String, T> records) {
        List<ConsumerRecord<String, T>> list = new ArrayList<>(records.count());
        for (ConsumerRecord<String, T> record : records) {
            list.add(record);
        }
        return list;
    }

    private Map<TopicPartition, OffsetAndMetadata> offsets(ConsumerRecords<String, T> records) {
        Map<TopicPartition, OffsetAndMetadata> offsets = new HashMap<>();
        for (TopicPartition partition : records.partitions()) {
            List<ConsumerRecord<String, T>> partitionRecords = records.records(partition);
            if (!partitionRecords.isEmpty()) {
                long nextOffset = partitionRecords.get(partitionRecords.size() - 1).offset() + 1;
                offsets.put(partition, new OffsetAndMetadata(nextOffset));
            }
        }
        return offsets;
    }


    private void closeClients() {
        KafkaProducer<String, Object> currentProducer = producer;
        producer = null;
        if (currentProducer != null) {
            try {
                currentProducer.close(Duration.ofSeconds(5));
            } catch (RuntimeException e) {
                log.warn("[{}] producer close failed", name, e);
            }
        }
        KafkaConsumer<String, T> currentConsumer = consumer;
        consumer = null;
        if (currentConsumer != null) {
            try {
                currentConsumer.close(Duration.ofSeconds(5));
            } catch (RuntimeException e) {
                log.warn("[{}] consumer close failed", name, e);
            }
        }
    }

    /** 一次非空 poll 的结果。 */
    record PolledBatch<T>(ConsumerRecords<String, T> records) {
    }
}
