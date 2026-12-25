package com.exchange.bootstrap.launcher;

import com.exchange.bootstrap.config.ServiceConfig;
import com.exchange.bootstrap.metrics.MetricsHttpServer;
import com.exchange.bootstrap.service.AeronOrderHandler;
import com.exchange.bootstrap.service.AeronSettings;
import com.exchange.gateway.batch.BatchTestHttpServer;
import com.exchange.gateway.net.GatewayServer;
import com.exchange.transport.aeron.AeronSupport;
import com.exchange.wal.metrics.AeronStreamQueueMetrics;
import com.exchange.wal.metrics.QueueMetrics;
import com.exchange.wal.metrics.QueueMetricsRegistry;
import io.aeron.Aeron;
import java.lang.System.Logger;
import java.lang.System.Logger.Level;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;

/**
 * Gateway 服务：Netty TCP+SBE 接入，按交易对把委托路由到对应的 Order Slot Stream（并行下单入口）。
 */
public final class GatewayMain {

    private static final Logger LOG = System.getLogger(GatewayMain.class.getName());

    private GatewayMain() {
    }

    public static void main(String[] args) throws Exception {
        ServiceConfig config = ServiceConfig.load("gateway");
        AeronSettings settings = AeronSettings.from(config);
        long rpcTimeout = config.getInt("rpc.timeout-ms", 3000);
        Aeron aeron = AeronSupport.connect(settings.aeronDir());
        AeronOrderHandler handler = AeronOrderHandler.open(
                aeron,
                settings,
                rpcTimeout,
                config.getInt("order.query-stream", 1_500),
                config.getInt("order.query-reply-stream", 1_501));
        GatewayServer server = new GatewayServer(
                config.getInt("gateway.port", 9090),
                handler,
                config.getInt("gateway.max-requests-per-second", 1000),
                config.getInt("gateway.worker-threads", 2));
        int port = server.start();
        List<AeronStreamQueueMetrics.StreamQueue> aeronStreams = new ArrayList<>();
        for (int slot = 0; slot < handler.slotCount(); slot++) {
            aeronStreams.add(new AeronStreamQueueMetrics.StreamQueue(
                    "order-result-" + slot + "-aeron", settings.orderReplyStream(slot)));
        }
        AeronStreamQueueMetrics aeronQueues =
                new AeronStreamQueueMetrics(aeron, aeronStreams);
        MetricsHttpServer metrics = MetricsHttpServer.start(config.getInt("metrics.port", 9101));
        BatchTestHttpServer batchTest = null;
        if (config.getBoolean("gateway.batch-test.enabled", false)) {
            batchTest = BatchTestHttpServer.start(
                    config.get("gateway.batch-test.host", "127.0.0.1"),
                    config.getInt("gateway.batch-test.port", 9105),
                    handler,
                    config.getInt("gateway.batch-test.max-orders", 1_000_000),
                    config.getInt("gateway.batch-test.threads", 4));
            LOG.log(Level.WARNING, "gateway batchTest enabled (test only): http://{0}:{1}/batchTest",
                    config.get("gateway.batch-test.host", "127.0.0.1"),
                    Integer.toString(batchTest.port()));
            QueueMetricsRegistry.register(QueueMetrics.of(
                    "gateway-batch-http-active", batchTest::activeRequests, batchTest::threads));
            QueueMetricsRegistry.register(QueueMetrics.of(
                    "gateway-batch-http-queue", batchTest::queuedRequests, () -> -1));
        }
        BatchTestHttpServer finalBatchTest = batchTest;
        AeronStreamQueueMetrics finalAeronQueues = aeronQueues;
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            if (finalBatchTest != null) {
                finalBatchTest.close();
            }
            metrics.close();
            finalAeronQueues.close();
            server.close();
            handler.close();
            aeron.close();
        }));
        LOG.log(Level.INFO, "gateway listening on port {0}, metrics on {1}, order RPC dir={2} channel={3} "
                        + "orderSlots={4} orderSubmitWalStream={5} resultStreams={6}~{7} workerThreads={8}, "
                        + "maxRequestsPerSecond={9}",
                Integer.toString(port), Integer.toString(metrics.port()),
                settings.aeronDir(), settings.channel(),
                Integer.toString(handler.slotCount()),
                Integer.toString(settings.orderSubmitWalStream()),
                Integer.toString(settings.orderReplyStream(0)),
                Integer.toString(settings.orderReplyStream(handler.slotCount() - 1)),
                Integer.toString(config.getInt("gateway.worker-threads", 2)),
                Integer.toString(config.getInt("gateway.max-requests-per-second", 1000)));
        new CountDownLatch(1).await();
    }
}
