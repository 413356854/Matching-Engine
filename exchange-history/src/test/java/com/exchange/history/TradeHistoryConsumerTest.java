package com.exchange.history;

import static org.assertj.core.api.Assertions.assertThat;

import com.exchange.common.history.TradeHistoryRecord;
import com.exchange.common.rpc.TradeHistoryBatchCodec;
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

class TradeHistoryConsumerTest {

    private static final String CHANNEL = "aeron:ipc";

    @TempDir
    Path tempDir;

    @Test
    void consumesTradeHistoryBatchesFromTheSlotStream() throws Exception {
        Path aeronDir = tempDir.resolve("aeron");
        Files.createDirectories(aeronDir);
        MediaDriver driver = MediaDriver.launch(new MediaDriver.Context()
                .aeronDirectoryName(aeronDir.toAbsolutePath().toString())
                .dirDeleteOnStart(true)
                .dirDeleteOnShutdown(true)
                .warnIfDirectoryExists(false));
        try (Aeron aeron = AeronSupport.connect(aeronDir)) {
            int[] streams = {1_400, 1_401};
            List<TradeHistoryRecord> received =
                    Collections.synchronizedList(new ArrayList<TradeHistoryRecord>());
            try (TradeHistoryConsumer consumer = new TradeHistoryConsumer(
                    aeron, CHANNEL, streams, records -> {
                        // 消费端记录为池化复用对象，断言方保存独立副本。
                        for (TradeHistoryRecord record : records) {
                            received.add(record.copy());
                        }
                    })) {
                consumer.start();
                try (Publication publication = aeron.addPublication(CHANNEL, streams[1])) {
                    TradeHistoryRecord first = new TradeHistoryRecord(
                            42L, 1, 99L, 10L, 990L, 21L, 11L, (byte) 0,
                            1_700_000_000_000_000L);
                    TradeHistoryRecord second = new TradeHistoryRecord(
                            43L, 1, 98L, 5L, 490L, 22L, 12L, (byte) 1,
                            1_700_000_000_001_000L);
                    offer(publication, TradeHistoryBatchCodec.encode(1, List.of(first, second)));
                    await(() -> received.size() == 2
                            && consumer.recordsReceived() == 2L, 5_000L);
                    assertThat(received).containsExactly(first, second);
                    assertThat(consumer.batchesReceived()).isEqualTo(1L);
                    assertThat(consumer.decodeErrors()).isZero();
                    assertThat(consumer.statusJson()).contains("\"records\":2");

                    // 第二批：复用池内记录实例后，已保存的断言副本与第二批字段都不串数据。
                    TradeHistoryRecord third = new TradeHistoryRecord(
                            44L, 2, 97L, 7L, 679L, 23L, 13L, (byte) 1,
                            1_700_000_000_002_000L);
                    offer(publication, TradeHistoryBatchCodec.encode(1, List.of(third)));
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
        throw new AssertionError("trade history batch offer timed out");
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
