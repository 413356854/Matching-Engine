package com.exchange.bootstrap.launcher;

import com.exchange.bootstrap.config.ServiceConfig;
import com.exchange.bootstrap.metrics.MetricsHttpServer;
import com.exchange.bootstrap.service.AeronAccountClient;
import com.exchange.bootstrap.service.AeronOrderServer;
import com.exchange.bootstrap.service.AeronSettings;
import com.exchange.order.entrust.OrderService;
import com.exchange.transport.aeron.AeronRpcClient;
import java.lang.System.Logger;
import java.lang.System.Logger.Level;
import java.util.Map;
import java.util.concurrent.CountDownLatch;

/** Order service: Aeron gateway requests + Aeron account client; matching runs in-process. */
public final class OrderMain {

    private static final Logger LOG = System.getLogger(OrderMain.class.getName());

    private OrderMain() {
    }

    public static void main(String[] args) throws Exception {
        ServiceConfig config = ServiceConfig.load("order");
        AeronSettings settings = AeronSettings.from(config);
        long rpcTimeout = config.getInt("rpc.timeout-ms", 3000);
        AeronRpcClient accountRpc = AeronRpcClient.open(
                settings.aeronDir(), settings.channel(),
                settings.accountRequestStream(), settings.accountReplyStream());
        AeronAccountClient accountClient = new AeronAccountClient(accountRpc, rpcTimeout);
        OrderService orderService = new OrderService(
                accountClient,
                Map.of(1, new OrderService.EngineSpec(
                        config.getInt("order.engine.order-capacity", 65536),
                        config.getInt("order.engine.level-capacity", 65536))));
        AeronOrderServer server = AeronOrderServer.start(settings, orderService);
        MetricsHttpServer metrics = MetricsHttpServer.start(config.getInt("metrics.port", 9102));
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            metrics.close();
            server.close();
            accountClient.close();
        }));
        LOG.log(Level.INFO, "order service listening: dir={0} channel={1} req={2} resp={3} metrics={4}",
                settings.aeronDir(), settings.channel(),
                settings.orderRequestStream(), settings.orderReplyStream(), metrics.port());
        new CountDownLatch(1).await();
    }
}