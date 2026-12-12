package com.exchange.bootstrap.launcher;

import com.exchange.bootstrap.config.ServiceConfig;
import java.lang.System.Logger;
import java.lang.System.Logger.Level;
import java.util.concurrent.CountDownLatch;

/** Market data launcher: Kafka publishing is implemented in phase 6. */
public final class MarketDataMain {

    private static final Logger LOG = System.getLogger(MarketDataMain.class.getName());

    private MarketDataMain() {
    }

    public static void main(String[] args) throws Exception {
        ServiceConfig config = ServiceConfig.load("marketdata");
        LOG.log(Level.INFO, "marketdata service ready: kafkaEnabled={0}",
                config.getBoolean("exchange.kafka.enabled", false));
        new CountDownLatch(1).await();
    }
}