package com.exchange.bootstrap.service;

import static org.assertj.core.api.Assertions.assertThat;

import com.exchange.transport.SlotStreamTopology;
import com.exchange.transport.aeron.AeronSupport;
import io.aeron.Aeron;
import io.aeron.driver.MediaDriver;
import java.nio.file.Files;
import java.nio.file.Path;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** order-submit-wal 单流 term 覆盖：全局 driver 默认 8m，该流 publication 为 16m（窗口 8 MiB）。 */
class AeronOrderHandlerTermTest {

    @TempDir
    Path tempDir;

    @Test
    void orderSubmitWalPublicationOverridesTermLengthToSixteenMegabytes() throws Exception {
        Path aeronDir = tempDir.resolve("aeron");
        Files.createDirectories(aeronDir);
        MediaDriver driver = MediaDriver.launch(new MediaDriver.Context()
                .aeronDirectoryName(aeronDir.toAbsolutePath().toString())
                .ipcTermBufferLength(8 * 1024 * 1024)
                .dirDeleteOnStart(true)
                .dirDeleteOnShutdown(true)
                .warnIfDirectoryExists(false));
        Aeron aeron = null;
        AeronOrderHandler handler = null;
        try {
            AeronSettings settings = new AeronSettings(
                    aeronDir, "aeron:ipc", SlotStreamTopology.single(1_001, 1_007, 1_002, 1_003));
            aeron = AeronSupport.connect(aeronDir);
            handler = AeronOrderHandler.open(aeron, settings, 3_000L);
            assertThat(handler.orderSubmitWalTermBufferLength()).isEqualTo(16 * 1024 * 1024);
        } finally {
            if (handler != null) {
                handler.close();
            }
            if (aeron != null) {
                aeron.close();
            }
            driver.close();
        }
    }

    @Test
    void orderSubmitWalChannelAppendsOrReplacesTermLengthParameter() {
        assertThat(AeronOrderHandler.orderSubmitWalChannel("aeron:ipc", "16m"))
                .isEqualTo("aeron:ipc?term-length=16m");
        assertThat(AeronOrderHandler.orderSubmitWalChannel("aeron:ipc?sparse=true", "16m"))
                .isEqualTo("aeron:ipc?sparse=true&term-length=16m");
        assertThat(AeronOrderHandler.orderSubmitWalChannel(
                "aeron:ipc?term-length=8m&sparse=true", "16m"))
                .isEqualTo("aeron:ipc?term-length=16m&sparse=true");
        assertThat(AeronOrderHandler.orderSubmitWalChannel("aeron:ipc", null))
                .isEqualTo("aeron:ipc");
    }
}
