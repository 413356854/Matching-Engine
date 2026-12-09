package com.me.kafka;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.kafka.clients.producer.Callback;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * 两段式 offset-seq：包内普通记录全部 broker-ack 后才发送 marker（offset-seq）。
 */
class ModuleCommitPipelineMarkerTest {

    private final KafkaClientFactory factory = mock(KafkaClientFactory.class);
    private final KafkaProducer<String, Object> producer = mock(KafkaProducer.class);
    private final FatalState fatalState = new FatalState();
    private final ModuleCommitPipeline pipeline = new ModuleCommitPipeline(
            "test-committer", factory, fatalState, 4, 1,
            mock(DurabilityGateService.class), null);
    private final AtomicReference<Callback> businessCallback = new AtomicReference<>();
    private final AtomicReference<Callback> markerCallback = new AtomicReference<>();
    private final CountDownLatch businessSent = new CountDownLatch(1);
    private final CountDownLatch markerSent = new CountDownLatch(1);

    @BeforeEach
    void start() {
        when(factory.createCommitProducer("test-committer", 0)).thenReturn(producer);
        when(producer.send(any(ProducerRecord.class), any(Callback.class))).thenAnswer(invocation -> {
            ProducerRecord<?, ?> record = invocation.getArgument(0);
            Callback callback = invocation.getArgument(1);
            if ("offset-seq".equals(record.topic())) {
                markerCallback.set(callback);
                markerSent.countDown();
            } else {
                businessCallback.set(callback);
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
    void markerIsSentOnlyAfterBusinessRecordsAck() throws Exception {
        enqueue(List.of(business("biz")), List.of(business("offset-seq")));

        assertTrue(businessSent.await(5, TimeUnit.SECONDS));
        assertFalse(markerSent.await(300, TimeUnit.MILLISECONDS),
                "offset-seq must wait for the package's business records");

        businessCallback.get().onCompletion(null, null);

        assertTrue(markerSent.await(5, TimeUnit.SECONDS));
    }

    @Test
    void markerIsNotSentWhenBusinessRecordFails() throws Exception {
        enqueue(List.of(business("biz")), List.of(business("offset-seq")));

        assertTrue(businessSent.await(5, TimeUnit.SECONDS));
        businessCallback.get().onCompletion(null, new RuntimeException("broker down"));

        assertTrue(fatalState.isFatal());
        assertFalse(markerSent.await(300, TimeUnit.MILLISECONDS));
    }

    @Test
    void markerWithNoBusinessRecordsIsSentImmediately() throws Exception {
        enqueue(List.of(), List.of(business("offset-seq")));

        assertTrue(markerSent.await(5, TimeUnit.SECONDS));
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
