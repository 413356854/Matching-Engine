package com.exchange.history;

import static org.assertj.core.api.Assertions.assertThat;

import com.exchange.common.history.FundsFlowRecord;
import com.exchange.common.history.FundsOp;
import com.exchange.common.rpc.FundsFlowBatchCodec;
import com.exchange.transport.aeron.AeronSupport;
import io.aeron.Aeron;
import io.aeron.Publication;
import io.aeron.driver.MediaDriver;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.locks.LockSupport;
import org.agrona.concurrent.UnsafeBuffer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class FundsFlowConsumerTest {

    private static final String CHANNEL = "aeron:ipc";

    @TempDir
    Path tempDir;

    @Test
    void consumesFundsFlowBatchesFromTheAccountStream() throws Exception {
        Path aeronDir = tempDir.resolve("aeron");
        Files.createDirectories(aeronDir);
        MediaDriver driver = MediaDriver.launch(new MediaDriver.Context()
                .aeronDirectoryName(aeronDir.toAbsolutePath().toString())
                .dirDeleteOnStart(true)
                .dirDeleteOnShutdown(true)
                .warnIfDirectoryExists(false));
        try (Aeron aeron = AeronSupport.connect(aeronDir)) {
            int stream = 1_600;
            List<FundsFlowRecord> received =
                    Collections.synchronizedList(new ArrayList<FundsFlowRecord>());
            try (FundsFlowConsumer consumer = new FundsFlowConsumer(
                    aeron, CHANNEL, stream, records -> {
                        // 消费端记录为池化复用对象，断言方保存独立副本。
                        for (FundsFlowRecord record : records) {
                            received.add(record.copy());
                        }
                    })) {
                consumer.start();
                try (Publication publication = aeron.addPublication(CHANNEL, stream)) {
                    FundsFlowRecord first = new FundsFlowRecord(
                            1L, 101L, 1, FundsOp.DEPOSIT, 0L, 0L,
                            10_000L, 10_000L, 0L, 1_700_000_000_000_000L);
                    FundsFlowRecord second = new FundsFlowRecord(
                            2L, 101L, 1, FundsOp.FREEZE, 9L, 0L,
                            1_000L, 9_000L, 1_000L, 1_700_000_000_001_000L);
                    offer(publication, FundsFlowBatchCodec.encode(1, List.of(first, second)));
                    await(() -> received.size() == 2
                            && consumer.recordsReceived() == 2L, 5_000L);
                    assertThat(received).containsExactly(first, second);
                    assertThat(consumer.batchesReceived()).isEqualTo(1L);
                    assertThat(consumer.decodeErrors()).isZero();
                    assertThat(consumer.statusJson())
                            .contains("\"records\":2")
                            .contains("\"lastSlot\":1");

                    // 第二批：复用池内记录实例后，已保存的断言副本与第二批字段都不串数据。
                    FundsFlowRecord third = new FundsFlowRecord(
                            3L, 202L, 2, FundsOp.SETTLE, 11L, 12L,
                            500L, 4_500L, 250L, 1_700_000_000_002_000L);
                    offer(publication, FundsFlowBatchCodec.encode(1, List.of(third)));
                    await(() -> received.size() == 3
                            && consumer.recordsReceived() == 3L, 5_000L);
                    assertThat(received).containsExactly(first, second, third);
                    assertThat(consumer.batchesReceived()).isEqualTo(2L);
                    assertThat(consumer.decodeErrors()).isZero();
                    assertThat(consumer.statusJson())
                            .contains("\"records\":3")
                            .contains("\"lastSlot\":1");
                }
            }
        } finally {
            driver.close();
        }
    }

    private static void offer(Publication publication, byte[] payload) {
        UnsafeBuffer buffer = new UnsafeBuffer(payload);
        long deadline = System.nanoTime() + 5_000_000_000L;
        while (System.nanoTime() < deadline) {
            if (publication.offer(buffer, 0, payload.length) >= 0L) {
                return;
            }
            LockSupport.parkNanos(100_000L);
        }
        throw new AssertionError("funds flow batch offer timed out");
    }

    private static void await(java.util.function.BooleanSupplier condition, long timeoutMillis) {
        long deadline = System.nanoTime() + timeoutMillis * 1_000_000L;
        while (System.nanoTime() < deadline) {
            if (condition.getAsBoolean()) {
                return;
            }
            LockSupport.parkNanos(200_000L);
        }
        throw new AssertionError("condition timed out after " + timeoutMillis + "ms");
    }
}
