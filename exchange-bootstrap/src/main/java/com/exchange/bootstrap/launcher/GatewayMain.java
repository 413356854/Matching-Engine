package com.exchange.bootstrap.launcher;

import com.exchange.bootstrap.config.ServiceConfig;
import com.exchange.bootstrap.metrics.MetricsHttpServer;
import com.exchange.bootstrap.service.AeronOrderHandler;
import com.exchange.bootstrap.service.AeronSettings;
import com.exchange.gateway.net.GatewayServer;
import com.exchange.transport.aeron.AeronRpcClient;
import java.lang.System.Logger;
import java.lang.System.Logger.Level;
import java.util.concurrent.CountDownLatch;

/** Gateway service: Netty TCP+SBE ingress, Aeron requests to the Order service. */
public final class GatewayMain {

    private static final Logger LOG = System.getLogger(GatewayMain.class.getName());

    private GatewayMain() {
    }

    public static void main(String[] args) throws Exception {
        ServiceConfig config = ServiceConfig.load("gateway");
        AeronSettings settings = AeronSettings.from(config);
        long rpcTimeout = config.getInt("rpc.timeout-ms", 3000);
        AeronRpcClient orderRpc = AeronRpcClient.open(
                settings.aeronDir(), settings.channel(),
                settings.orderRequestStream(), settings.orderReplyStream());
        AeronOrderHandler handler = new AeronOrderHandler(orderRpc, rpcTimeout);
        GatewayServer server = new GatewayServer(
                config.getInt("gateway.port", 9090),
                handler,
                config.getInt("gateway.max-requests-per-second", 1000));
        int port = server.start();
        MetricsHttpServer metrics = MetricsHttpServer.start(config.getInt("metrics.port", 9101));
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            metrics.close();
            server.close();
            handler.close();
        }));
        LOG.log(Level.INFO, "gateway listening on port {0}, metrics on {1}, order RPC dir={2} channel={3}",
                port, metrics.port(), settings.aeronDir(), settings.channel());
        new CountDownLatch(1).await();
    }
}