package com.me.kafka;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.producer.Callback;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * offset-seq 直发：committer 在本包普通记录之后立即发送 marker，不等待 broker-ack。
 */
class ModuleCommitPipelineMarkerTest {

    private final KafkaClientFactory factory = mock(KafkaClientFactory.class);
    private final KafkaProducer<String, Object> producer = mock(KafkaProducer.class);
    private final FatalState fatalState = new FatalState();
    private final ModuleCommitPipeline pipeline = new ModuleCommitPipeline(
            "test-committer", factory, fatalState, 4, 1,
            mock(DurabilityGateService.class), null);
    private final List<String> sentTopics = new CopyOnWriteArrayList<>();
    private final CountDownLatch businessSent = new CountDownLatch(1);
    private final CountDownLatch markerSent = new CountDownLatch(1);

    @BeforeEach
    void start() {
        when(factory.createCommitProducer("test-committer", 0)).thenReturn(producer);
        when(producer.send(any(ProducerRecord.class), any(Callback.class))).thenAnswer(invocation -> {
            ProducerRecord<?, ?> record = invocation.getArgument(0);
            sentTopics.add(record.topic());
            if ("offset-seq".equals(record.topic())) {
                markerSent.countDown();
            } else {
                businessSent.countDown();
            }
            return null;
        });
        pipeline.start();
    }

    @AfterEach
    void stop() {
        pipeline.stop();
    }

    @Test
    void markerIsSentRightAfterBusinessRecordsWithoutWaitingForAck() throws Exception {
        enqueue(List.of(business("biz")), List.of(business("offset-seq")));

        assertTrue(businessSent.await(5, TimeUnit.SECONDS));
        // 业务记录的回调从未触发：offset-seq 不依赖 broker-ack。
        assertTrue(markerSent.await(5, TimeUnit.SECONDS),
                "offset-seq must not wait for the package's broker acks");
        assertEquals(List.of("biz", "offset-seq"), sentTopics);
    }

    @Test
    void markerWithNoBusinessRecordsIsSentImmediately() throws Exception {
        enqueue(List.of(), List.of(business("offset-seq")));

        assertTrue(markerSent.await(5, TimeUnit.SECONDS));
        assertEquals(List.of("offset-seq"), sentTopics);
    }

    private void enqueue(List<ProducerRecord<String, Object>> records,
                         List<ProducerRecord<String, Object>> markers) throws Exception {
        pipeline.enqueue(new SendPackage("test", records, markers,
                Map.of(), null, null, 0L));
    }

    private static ProducerRecord<String, Object> business(String topic) {
        return new ProducerRecord<>(topic, "key", "value");
    }
}
