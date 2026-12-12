package com.exchange.bootstrap.launcher;

import com.exchange.account.partition.AccountEngine;
import com.exchange.account.settlement.SymbolAssets;
import com.exchange.bootstrap.config.ServiceConfig;
import com.exchange.bootstrap.metrics.MetricsHttpServer;
import com.exchange.bootstrap.service.InProcessAccountClient;
import com.exchange.bootstrap.service.InProcessOrderHandler;
import com.exchange.gateway.net.GatewayServer;
import com.exchange.order.entrust.OrderService;
import java.lang.System.Logger;
import java.lang.System.Logger.Level;
import java.util.Map;
import java.util.concurrent.CountDownLatch;

/** Dev all-in-one launcher: Gateway + Order + Account in one JVM (phase 5 integration mode). */
public final class DevAllMain {

    private static final Logger LOG = System.getLogger(DevAllMain.class.getName());

    private DevAllMain() {
    }

    public static void main(String[] args) throws Exception {
        ServiceConfig config = ServiceConfig.load("gateway");
        int port = config.getInt("gateway.port", 9090);
        int maxRequestsPerSecond = config.getInt("gateway.max-requests-per-second", 1_000);

        SymbolAssets symbols = new SymbolAssets(2, 2);
        symbols.register(1, 0, 1);
        AccountEngine accounts = new AccountEngine(64, 2, 4, symbols, 4_096, 65_536);
        // demo accounts for local smoke tests
        accounts.deposit(101L, 1, 1_000_000L);
        accounts.deposit(202L, 0, 100L);

        OrderService orderService = new OrderService(
                new InProcessAccountClient(accounts),
                Map.of(1, new OrderService.EngineSpec(65_536, 65_536)));
        GatewayServer server =
                new GatewayServer(port, new InProcessOrderHandler(orderService), maxRequestsPerSecond);
        int actualPort = server.start();
        MetricsHttpServer metrics = MetricsHttpServer.start(config.getInt("metrics.port", 9101));
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            metrics.close();
            server.close();
        }));
        LOG.log(Level.INFO, "dev all-in-one gateway listening on port {0}, metrics on {1}",
                actualPort, metrics.port());
        new CountDownLatch(1).await();
    }
}