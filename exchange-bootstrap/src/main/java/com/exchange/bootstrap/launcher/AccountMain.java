package com.exchange.bootstrap.launcher;

import com.exchange.account.partition.AccountEngine;
import com.exchange.account.settlement.SymbolAssets;
import com.exchange.bootstrap.config.ServiceConfig;
import com.exchange.bootstrap.metrics.MetricsHttpServer;
import com.exchange.bootstrap.service.AeronAccountServer;
import com.exchange.bootstrap.service.AeronSettings;
import java.lang.System.Logger;
import java.lang.System.Logger.Level;
import java.util.concurrent.CountDownLatch;

/** Account service: Aeron request/response endpoint over the in-memory AccountEngine. */
public final class AccountMain {

    private static final Logger LOG = System.getLogger(AccountMain.class.getName());

    private AccountMain() {
    }

    public static void main(String[] args) throws Exception {
        ServiceConfig config = ServiceConfig.load("account");
        AeronSettings settings = AeronSettings.from(config);
        SymbolAssets symbols = new SymbolAssets(2, 2);
        symbols.register(1, 0, 1);
        int slotCount = config.getInt("account.slot-count", 4);
        AccountEngine engine = new AccountEngine(
                config.getInt("account.max-accounts", 4096),
                2,
                slotCount,
                symbols,
                config.getInt("account.freeze-capacity", 4096),
                config.getInt("account.leg-capacity", 131072));
        if (config.getBoolean("account.demo-seed", true)) {
            engine.deposit(101L, 1, 1_000_000L);
            engine.deposit(202L, 0, 100L);
        }
        AeronAccountServer server = AeronAccountServer.start(settings, engine);
        MetricsHttpServer metrics = MetricsHttpServer.start(config.getInt("metrics.port", 9103));
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            metrics.close();
            server.close();
        }));
        LOG.log(Level.INFO, "account service listening: dir={0} channel={1} req={2} resp={3} metrics={4}",
                settings.aeronDir(), settings.channel(),
                settings.accountRequestStream(), settings.accountReplyStream(), metrics.port());
        new CountDownLatch(1).await();
    }
}