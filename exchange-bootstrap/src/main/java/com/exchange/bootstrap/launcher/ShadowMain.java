package com.exchange.bootstrap.launcher;

import com.exchange.bootstrap.config.ServiceConfig;
import java.lang.System.Logger;
import java.lang.System.Logger.Level;
import java.util.concurrent.CountDownLatch;

/** Shadow service launcher (replay workers are assembled by bootstrap when WAL paths are configured). */
public final class ShadowMain {

    private static final Logger LOG = System.getLogger(ShadowMain.class.getName());

    private ShadowMain() {
    }

    public static void main(String[] args) throws Exception {
        ServiceConfig config = ServiceConfig.load("shadow");
        LOG.log(Level.INFO, "shadow service ready: walDir={0}, snapshotDir={1}",
                config.get("shadow.wal-dir", "./data/order"),
                config.get("shadow.snapshot-dir", "./data/shadow"));
        new CountDownLatch(1).await();
    }
}