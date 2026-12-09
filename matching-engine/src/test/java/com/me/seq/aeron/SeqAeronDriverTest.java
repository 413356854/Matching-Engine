package com.me.seq.aeron;

import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Files;
import java.nio.file.Path;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** seq.aeron 宿主驱动的启动/就绪/关闭。 */
class SeqAeronDriverTest {

    @Test
    void launchesAndCreatesCnc(@TempDir Path dir) {
        Path aeronDir = dir.resolve("aeron");
        try (SeqAeronDriver driver = SeqAeronDriver.launch(new SeqAeronConfig(
                aeronDir.toString(), 1024 * 1024, true, true))) {
            assertTrue(SeqAeronDriver.awaitReady(aeronDir.toString(), 10_000));
            assertTrue(Files.isRegularFile(aeronDir.resolve("cnc.dat")),
                    "driver must create cnc.dat for clients");
            assertTrue(Files.isDirectory(Path.of(driver.aeronDir())));
        }
    }
}
