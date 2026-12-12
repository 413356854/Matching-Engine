package com.exchange.transport.aeron;

import io.aeron.Aeron;
import java.nio.file.Path;

/** Aeron client helpers (phase 5). The media driver is started by the launcher/tests. */
public final class AeronSupport {

    private AeronSupport() {
    }

    /** Connects a client to an existing (embedded or external) media driver. */
    public static Aeron connect(Path aeronDir) {
        return Aeron.connect(new Aeron.Context()
                .aeronDirectoryName(aeronDir.toAbsolutePath().toString())
                .idleStrategy(new org.agrona.concurrent.SleepingIdleStrategy(100)));
    }
}