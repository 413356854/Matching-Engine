package com.exchange.wal.aeron;

import static org.assertj.core.api.Assertions.assertThat;

import com.exchange.transport.aeron.AeronSupport;
import io.aeron.Aeron;
import io.aeron.Publication;
import io.aeron.driver.MediaDriver;
import java.nio.file.Path;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class WalMediaDriverTest {

    @TempDir
    Path tempDir;

    @Test
    void defaultsIpcTermBufferLengthToEightMegabytes() {
        assertThat(WalMediaDriver.DEFAULT_IPC_TERM_BUFFER_LENGTH)
                .isEqualTo(8 * 1024 * 1024);
        verifyIpcTermBufferLength(WalMediaDriver.DEFAULT_IPC_TERM_BUFFER_LENGTH, false);
    }

    @Test
    void appliesConfiguredIpcTermBufferLength() {
        verifyIpcTermBufferLength(4 * 1024 * 1024, true);
    }

    private void verifyIpcTermBufferLength(int expected, boolean explicit) {
        Path aeronDir = tempDir.resolve("aeron-" + expected);
        MediaDriver driver = explicit
                ? WalMediaDriver.launch(aeronDir, true, true, expected)
                : WalMediaDriver.launch(aeronDir, true, true);
        try (Aeron aeron = AeronSupport.connect(aeronDir)) {
            Publication publication = aeron.addPublication("aeron:ipc", 7_001);
            try {
                assertThat(publication.termBufferLength()).isEqualTo(expected);
                // 默认 IPC MTU 1408 不随 term 长度变化：maxPayload 仍为 1376，分片数与
                // 水位占位粒度（10000）与 fragment 上限（FREEZE_POLL_FRAGMENTS=330 / POLL_FRAGMENTS=390 / ORDER_POLL_FRAGMENTS=10000）不变。
                assertThat(publication.maxPayloadLength()).isEqualTo(1_376);
            } finally {
                publication.close();
            }
        } finally {
            driver.close();
        }
    }
}
