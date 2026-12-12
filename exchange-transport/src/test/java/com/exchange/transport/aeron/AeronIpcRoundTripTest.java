package com.exchange.transport.aeron;

import static org.assertj.core.api.Assertions.assertThat;

import io.aeron.driver.MediaDriver;
import java.nio.file.Files;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class AeronIpcRoundTripTest {

    @TempDir
    Path tempDir;

    @Test
    void ipcRoundTripWithEmbeddedDriver() throws Exception {
        Path aeronDir = tempDir.resolve("aeron");
        Files.createDirectories(aeronDir);
        MediaDriver driver = MediaDriver.launch(new MediaDriver.Context()
                .aeronDirectoryName(aeronDir.toAbsolutePath().toString())
                .dirDeleteOnStart(true)
                .dirDeleteOnShutdown(true)
                .warnIfDirectoryExists(false));
        AeronTransport subscriber = null;
        AeronTransport publisher = null;
        try {
            subscriber = AeronTransport.open(aeronDir, "aeron:ipc", 1_001);
            publisher = AeronTransport.open(aeronDir, "aeron:ipc", 1_001);
            List<String> received = new CopyOnWriteArrayList<>();
            subscriber.start(payload -> received.add(new String(payload, StandardCharsets.UTF_8)));
            publisher.start(payload -> { });

            sendWithRetry(publisher, "hello-aeron");
            sendWithRetry(publisher, "second-message");
            sendWithRetry(publisher, "third-message");

            assertThat(subscriber.awaitReceived(3L, 10_000L)).isTrue();
            assertThat(received).containsExactly("hello-aeron", "second-message", "third-message");
            assertThat(publisher.offeredCount()).isEqualTo(3L);
            assertThat(publisher.backpressureCount()).isZero();
        } finally {
            if (publisher != null) {
                publisher.close();
            }
            if (subscriber != null) {
                subscriber.close();
            }
            driver.close();
        }
    }

    private static void sendWithRetry(AeronTransport transport, String message) throws Exception {
        byte[] payload = message.getBytes(StandardCharsets.UTF_8);
        long deadline = System.nanoTime() + 10_000_000_000L;
        while (!transport.send(payload)) {
            if (System.nanoTime() > deadline) {
                throw new IllegalStateException("Aeron send timed out");
            }
            Thread.sleep(5L);
        }
    }
}