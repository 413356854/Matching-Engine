package com.exchange.wal.metrics;

import static org.assertj.core.api.Assertions.assertThat;

import com.exchange.transport.aeron.AeronSupport;
import io.aeron.Aeron;
import io.aeron.Publication;
import io.aeron.Subscription;
import io.aeron.driver.MediaDriver;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;
import org.agrona.concurrent.UnsafeBuffer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** Aeron 传输队列积压指标：未消费字节、流控窗口与关闭清理。 */
class AeronStreamQueueMetricsTest {

    private static final String CHANNEL = "aeron:ipc";
    private static final int STREAM_ID = 61_001;
    private static final String QUEUE_NAME = "order-submit-wal-aeron-test";

    @TempDir
    Path tempDir;

    @AfterEach
    void clearRegistry() {
        QueueMetricsRegistry.clear();
    }

    @Test
    void reportsUnconsumedBytesAndUnregisters() throws Exception {
        Path aeronDir = tempDir.resolve("aeron");
        Files.createDirectories(aeronDir);
        MediaDriver driver = MediaDriver.launch(new MediaDriver.Context()
                .aeronDirectoryName(aeronDir.toAbsolutePath().toString())
                .dirDeleteOnStart(true)
                .dirDeleteOnShutdown(true)
                .warnIfDirectoryExists(false));
        try (Aeron aeron = AeronSupport.connect(aeronDir)) {
            try (Publication publication = aeron.addPublication(CHANNEL, STREAM_ID);
                    Subscription subscription = aeron.addSubscription(CHANNEL, STREAM_ID)) {
                await("publication connected", publication::isConnected, 5_000L);
                await("subscription image", () -> subscription.imageCount() > 0, 5_000L);

                AeronStreamQueueMetrics monitor = new AeronStreamQueueMetrics(
                        aeron,
                        List.of(new AeronStreamQueueMetrics.StreamQueue(
                                QUEUE_NAME, STREAM_ID)));
                try {
                    await("capacity visible",
                            () -> queue(QUEUE_NAME).capacity() > 0, 5_000L);
                    assertThat(queue(QUEUE_NAME).size()).isZero();

                    UnsafeBuffer payload = new UnsafeBuffer(new byte[1024]);
                    for (int i = 0; i < 3; i++) {
                        long deadline = System.nanoTime() + 3_000_000_000L;
                        while (publication.offer(payload) < 0L) {
                            if (System.nanoTime() > deadline) {
                                throw new AssertionError("offer timeout");
                            }
                            Thread.sleep(1L);
                        }
                    }

                    await("backlog visible",
                            () -> queue(QUEUE_NAME).size() > 0L, 5_000L);
                    assertThat(queue(QUEUE_NAME).utilization()).isPositive();

                    AtomicInteger received = new AtomicInteger();
                    await("subscription drains", () -> {
                        subscription.poll((buffer, offset, length, header) ->
                                received.incrementAndGet(), 16);
                        return received.get() >= 3;
                    }, 5_000L);
                    await("backlog drains",
                            () -> queue(QUEUE_NAME).size() == 0L, 5_000L);
                    assertThat(queue(QUEUE_NAME).capacity()).isPositive();
                } finally {
                    monitor.close();
                }

                assertThat(QueueMetricsRegistry.snapshot())
                        .extracting(QueueSnapshot::name)
                        .doesNotContain(QUEUE_NAME);
            }
        } finally {
            driver.close();
        }
    }

    private static QueueSnapshot queue(String name) {
        return QueueMetricsRegistry.snapshot().stream()
                .filter(item -> item.name().equals(name))
                .findFirst()
                .orElseThrow();
    }

    private static void await(
            String description, BooleanSupplier condition, long timeoutMillis)
            throws InterruptedException {
        long deadline = System.nanoTime() + timeoutMillis * 1_000_000L;
        while (System.nanoTime() < deadline) {
            if (condition.getAsBoolean()) {
                return;
            }
            Thread.sleep(10L);
        }
        throw new AssertionError("timeout waiting for " + description);
    }
}
