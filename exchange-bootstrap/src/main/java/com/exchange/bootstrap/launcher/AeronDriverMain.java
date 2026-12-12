package com.exchange.bootstrap.launcher;

import com.exchange.bootstrap.config.ServiceConfig;
import io.aeron.driver.MediaDriver;
import java.lang.System.Logger;
import java.lang.System.Logger.Level;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.concurrent.CountDownLatch;

/** Starts an embedded Aeron media driver for local multi-process use. */
public final class AeronDriverMain {

    private static final Logger LOG = System.getLogger(AeronDriverMain.class.getName());

    private AeronDriverMain() {
    }

    public static void main(String[] args) throws Exception {
        ServiceConfig config = ServiceConfig.load("aeron");
        Path dir = Path.of(config.get("aeron.dir", "./data/aeron")).toAbsolutePath();
        Files.createDirectories(dir);
        MediaDriver driver = MediaDriver.launch(new MediaDriver.Context()
                .aeronDirectoryName(dir.toString())
                .dirDeleteOnStart(false)
                .dirDeleteOnShutdown(false)
                .warnIfDirectoryExists(false));
        Runtime.getRuntime().addShutdownHook(new Thread(driver::close));
        LOG.log(Level.INFO, "aeron media driver ready: {0}", dir);
        new CountDownLatch(1).await();
    }
}