package com.me.kafka;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.kafka.clients.consumer.ConsumerGroupMetadata;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.Test;

/**
 * 验证失败策略：QuestDB 归档投影的 LOCAL_RETRY 不置全局 fatal，交易链路仍是 GLOBAL_FATAL。
 */
class KafkaConsumerRunnerFailurePolicyTest {

    private static final String TOPIC = "me.funds-batch";
    private static final TopicPartition PARTITION = new TopicPartition(TOPIC, 0);

    @Test
    void localRetryStageRetriesBatchWithoutGlobalFatal() {
        FatalState fatalState = new FatalState();
        AtomicInteger attempts = new AtomicInteger();
        KafkaBatchProcessor<String> processor = (records, output) -> {
            if (attempts.getAndIncrement() == 0) {
                throw new IllegalStateException("questdb unavailable");
            }
        };
        KafkaConsumerRunner<String> runner = newRunner(fatalState, processor,
                KafkaConsumerRunner.FailurePolicy.LOCAL_RETRY);

        runner.processBatch(records());

        assertEquals(2, attempts.get());
        assertFalse(fatalState.isFatal());
    }

    @Test
    void globalFatalStageStopsEngineOnFailure() {
        FatalState fatalState = new FatalState();
        AtomicInteger attempts = new AtomicInteger();
        KafkaBatchProcessor<String> processor = (records, output) -> {
            attempts.incrementAndGet();
            throw new IllegalStateException("kline aggregation failed");
        };
        KafkaConsumerRunner<String> runner = newRunner(fatalState, processor,
                KafkaConsumerRunner.FailurePolicy.GLOBAL_FATAL);

        assertThrows(IllegalStateException.class, () -> runner.processBatch(records()));

        assertEquals(1, attempts.get());
        assertTrue(fatalState.isFatal());
    }

    @Test
    void localRetryIsRejectedForStatefulStageWithCommitPipeline() {
        ModuleCommitPipeline pipeline = mock(ModuleCommitPipeline.class);

        assertThrows(IllegalArgumentException.class, () -> new KafkaConsumerRunner<>(
                "funds-flow", TOPIC, "test-group", String.class,
                (records, output) -> { }, properties(), mock(KafkaClientFactory.class),
                new FatalState(), pipeline, 10, 50,
                KafkaConsumerRunner.FailurePolicy.LOCAL_RETRY));
    }

    private static KafkaConsumerRunner<String> newRunner(
            FatalState fatalState, KafkaBatchProcessor<String> processor,
            KafkaConsumerRunner.FailurePolicy policy) {
        @SuppressWarnings("unchecked")
        KafkaConsumer<String, String> consumer = mock(KafkaConsumer.class);
        @SuppressWarnings("unchecked")
        KafkaProducer<String, Object> producer = mock(KafkaProducer.class);
        when(consumer.groupMetadata()).thenReturn(new ConsumerGroupMetadata("test-group"));
        return new KafkaConsumerRunner<>(
                "funds-flow", TOPIC, "test-group", String.class,
                processor, properties(), mock(KafkaClientFactory.class),
                fatalState, null, consumer, producer, policy);
    }

    private static ConsumerRecords<String, String> records() {
        ConsumerRecord<String, String> record =
                new ConsumerRecord<>(TOPIC, 0, 0L, "key", "value");
        return new ConsumerRecords<>(Map.of(PARTITION, List.of(record)));
    }

    private static KafkaClientProperties properties() {
        return new KafkaClientProperties(
                true,
                "localhost:9092",
                "test",
                1000L,
                10L,
                1,
                1000L,
                1000L,
                2L,
                32768,
                268_435_456,
                new KafkaClientProperties.Consumer(
                        false, "read_uncommitted", "earliest", false,
                        10, 10, 50, 1, 60_000, 45_000, Map.of()),
                new KafkaClientProperties.Producer(
                        "all", true, 5_000, 120_000, 2, 32768),
                new KafkaClientProperties.Admin(false, false),
                Map.of(),
                Map.of(),
                new KafkaClientProperties.Topic(8, 1));
    }
}
