package com.exchange.history;

import static org.assertj.core.api.Assertions.assertThat;

import com.exchange.common.history.OrderHistoryRecord;
import com.exchange.common.rpc.OrderHistoryBatchCodec;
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

class OrderHistoryConsumerTest {

    private static final String CHANNEL = "aeron:ipc";

    @TempDir
    Path tempDir;

    @Test
    void consumesOrderHistoryBatchesFromTheSlotStream() throws Exception {
        Path aeronDir = tempDir.resolve("aeron");
        Files.createDirectories(aeronDir);
        MediaDriver driver = MediaDriver.launch(new MediaDriver.Context()
                .aeronDirectoryName(aeronDir.toAbsolutePath().toString())
                .dirDeleteOnStart(true)
                .dirDeleteOnShutdown(true)
                .warnIfDirectoryExists(false));
        try (Aeron aeron = AeronSupport.connect(aeronDir)) {
            int[] streams = {1_300, 1_301};
            List<OrderHistoryRecord> received =
                    Collections.synchronizedList(new ArrayList<OrderHistoryRecord>());
            try (OrderHistoryConsumer consumer = new OrderHistoryConsumer(
                    aeron, CHANNEL, streams, records -> {
                        // 消费端记录为池化复用对象，断言方保存独立副本。
                        for (OrderHistoryRecord record : records) {
                            received.add(record.copy());
                        }
                    })) {
                consumer.start();
                try (Publication publication = aeron.addPublication(CHANNEL, streams[1])) {
                    OrderHistoryRecord first = new OrderHistoryRecord(
                            42L, 101L, 1, (byte) 1, (byte) 2,
                            99L, 10L, 10L, 0L,
                            1_700_000_000_000_000L, 1_700_000_000_005_000L);
                    OrderHistoryRecord second = new OrderHistoryRecord(
                            43L, 102L, 1, (byte) 0, (byte) 3,
                            98L, 5L, 2L, 3L,
                            1_700_000_000_001_000L, 1_700_000_000_006_000L);
                    offer(publication, OrderHistoryBatchCodec.encode(1, List.of(first, second)));
                    await(() -> received.size() == 2
                            && consumer.recordsReceived() == 2L, 5_000L);
                    assertThat(received).containsExactly(first, second);
                    assertThat(consumer.batchesReceived()).isEqualTo(1L);
                    assertThat(consumer.decodeErrors()).isZero();
                    assertThat(consumer.statusJson()).contains("\"records\":2");

                    // 第二批：复用池内记录实例后，已保存的断言副本与第二批字段都不串数据。
                    OrderHistoryRecord third = new OrderHistoryRecord(
                            44L, 103L, 2, (byte) 1, (byte) 1,
                            97L, 4L, 0L, 4L,
                            1_700_000_000_002_000L, 1_700_000_000_007_000L);
                    offer(publication, OrderHistoryBatchCodec.encode(1, List.of(third)));
                    await(() -> received.size() == 3
                            && consumer.recordsReceived() == 3L, 5_000L);
                    assertThat(received).containsExactly(first, second, third);
                    assertThat(consumer.batchesReceived()).isEqualTo(2L);
                    assertThat(consumer.decodeErrors()).isZero();
                    assertThat(consumer.statusJson()).contains("\"records\":3");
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
        throw new AssertionError("history batch offer timed out");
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
