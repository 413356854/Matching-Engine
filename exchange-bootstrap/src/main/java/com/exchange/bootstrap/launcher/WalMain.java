package com.exchange.bootstrap.launcher;

import com.exchange.bootstrap.config.ServiceConfig;
import com.exchange.bootstrap.metrics.WalConsumedHttpHandler;
import com.exchange.bootstrap.metrics.MetricsHttpServer;
import com.exchange.bootstrap.service.AeronSettings;
import com.exchange.common.rpc.WalConsumedQueryCodec;
import com.exchange.transport.aeron.AeronSupport;
import com.exchange.wal.aeron.WalConsumedQueryServer;
import com.exchange.wal.aeron.WalMediaDriver;
import com.exchange.wal.aeron.WalService;
import com.exchange.wal.metrics.AeronStreamQueueMetrics;
import io.aeron.Aeron;
import io.aeron.driver.MediaDriver;
import java.lang.System.Logger;
import java.lang.System.Logger.Level;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;

/**
 * WAL 服务：内嵌 Aeron MediaDriver（所有 Aeron driver 都由 WAL 模块配置并随 WAL 启停），
 * 同时消费 Order/Account 拆分后的四条 WAL 入口队列，先写 WAL 文件，再按 Slot 分发到对应队列。
 *
 * <p>启动顺序：wal（含 driver）→ account/order → gateway/admin。</p>
 */
public final class WalMain {

    private static final Logger LOG = System.getLogger(WalMain.class.getName());

    private WalMain() {
    }

    public static void main(String[] args) throws Exception {
        ServiceConfig config = ServiceConfig.load("wal");
        AeronSettings settings = AeronSettings.from(config);
        Path aeronDir = settings.aeronDir().toAbsolutePath();
        Path walDir = Path.of(config.get("wal.dir", "./data/wal"));
        // 新配置名按批次记录数（默认 1000 个批次记录/文件）；兼容旧配置名 wal.messages-per-file。
        int batchRecordsPerFile = config.getInt(
                "wal.batch-records-per-file",
                config.getInt("wal.messages-per-file",
                        WalService.DEFAULT_BATCH_RECORDS_PER_FILE));
        long commitIntervalMillis = config.getInt(
                "wal.commit-interval-ms",
                (int) WalService.DEFAULT_COMMIT_INTERVAL_MILLIS);
        int forceBatchRecords = config.getInt(
                "wal.force-batch-records",
                WalService.DEFAULT_FORCE_BATCH_RECORDS);
        int ringCapacity = config.getInt(
                "wal.ring-capacity", WalService.DEFAULT_RING_CAPACITY);
        int batchRecords = config.getInt(
                "wal.batch-records", WalService.DEFAULT_BATCH_RECORDS);
        long batchMaxWaitMillis = config.getInt(
                "wal.batch-max-wait-ms",
                (int) WalService.DEFAULT_BATCH_MAX_WAIT_MILLIS);
        long orderBatchMaxWaitMillis = config.getInt(
                "wal.order-batch-max-wait-ms",
                (int) WalService.DEFAULT_ORDER_BATCH_MAX_WAIT_MILLIS);
        int freezeAckWatermark = config.getInt(
                "wal.freeze-ack-watermark",
                WalService.DEFAULT_FREEZE_ACK_WATERMARK);
        int freezeWatermark = config.getInt(
                "wal.freeze-watermark",
                WalService.DEFAULT_FREEZE_WATERMARK);
        int settleWatermark = config.getInt(
                "wal.settle-watermark",
                WalService.DEFAULT_SETTLE_WATERMARK);
        int ipcTermBufferLength = config.getSize(
                "aeron.ipc.term.buffer.length",
                WalMediaDriver.DEFAULT_IPC_TERM_BUFFER_LENGTH);
        int restartApplyQueryStream = config.getInt(
                "wal.consumed-query-stream",
                WalConsumedQueryCodec.DEFAULT_QUERY_STREAM);
        int restartApplyReplyStream = config.getInt(
                "wal.consumed-reply-stream",
                WalConsumedQueryCodec.DEFAULT_REPLY_STREAM);
        int restartCompleteQueryStream = config.getInt(
                "wal.restart-complete-query-stream",
                WalConsumedQueryServer.DEFAULT_RESTART_COMPLETE_QUERY_STREAM);
        int restartCompleteReplyStream = config.getInt(
                "wal.restart-complete-reply-stream",
                WalConsumedQueryServer.DEFAULT_RESTART_COMPLETE_REPLY_STREAM);
        MediaDriver driver = WalMediaDriver.launch(
                aeronDir,
                config.getBoolean("aeron.dir-delete-on-start", true),
                config.getBoolean("aeron.dir-delete-on-shutdown", false),
                ipcTermBufferLength);
        LOG.log(Level.INFO, "aeron driver configured: dir={0} ipcTermBufferLength={1} ({2} KiB)",
                aeronDir, Integer.toString(ipcTermBufferLength), ipcTermBufferLength / 1024);

        Aeron aeron = null;
        WalService walService = null;
        WalConsumedQueryServer restartApplyServer = null;
        WalConsumedQueryServer restartCompleteServer = null;
        try {
            aeron = AeronSupport.connect(aeronDir);
            walService = WalService.start(
                    aeron, settings.channel(), settings.streams(), walDir,
                    batchRecordsPerFile, commitIntervalMillis, ringCapacity,
                    batchRecords, batchMaxWaitMillis, orderBatchMaxWaitMillis,
                    freezeAckWatermark, freezeWatermark, settleWatermark, forceBatchRecords);
            restartApplyServer = WalConsumedQueryServer.start(
                    aeron, settings.channel(),
                    restartApplyQueryStream, restartApplyReplyStream, walService);
            restartCompleteServer = WalConsumedQueryServer.startForRestartCompletion(
                    aeron, settings.channel(),
                    restartCompleteQueryStream, restartCompleteReplyStream, walService);
        } catch (RuntimeException e) {
            if (restartCompleteServer != null) {
                restartCompleteServer.close();
            }
            if (restartApplyServer != null) {
                restartApplyServer.close();
            }
            if (walService != null) {
                walService.close();
            }
            if (aeron != null) {
                aeron.close();
            }
            driver.close();
            throw e;
        }

        AeronStreamQueueMetrics aeronQueues = new AeronStreamQueueMetrics(
                aeron,
                List.of(
                        new AeronStreamQueueMetrics.StreamQueue(
                                "order-submit-wal-aeron", settings.orderSubmitWalStream()),
                        new AeronStreamQueueMetrics.StreamQueue(
                                "order-freeze-ack-wal-aeron",
                                settings.orderFreezeAckWalStream()),
                        new AeronStreamQueueMetrics.StreamQueue(
                                "account-freeze-wal-aeron", settings.accountFreezeWalStream()),
                        new AeronStreamQueueMetrics.StreamQueue(
                                "account-settle-wal-aeron", settings.accountSettleWalStream())));
        MetricsHttpServer metrics = MetricsHttpServer.start(
                config.getInt("metrics.port", 9104),
                Map.of(
                        "/order-wal-stats", walService::orderConsumerStatsJson,
                        "/account-wal-stats", walService::accountConsumerStatsJson),
                Map.of(
                        "/wal/consumed", new WalConsumedHttpHandler(walService),
                        "/wal/restart/apply", new WalConsumedHttpHandler(walService),
                        "/wal/restart/complete",
                        WalConsumedHttpHandler.restartComplete(walService)));
        WalService finalWalService = walService;
        Aeron finalAeron = aeron;
        AeronStreamQueueMetrics finalAeronQueues = aeronQueues;
        WalConsumedQueryServer finalRestartApplyServer = restartApplyServer;
        WalConsumedQueryServer finalRestartCompleteServer = restartCompleteServer;
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            finalRestartCompleteServer.close();
            finalRestartApplyServer.close();
            metrics.close();
            finalAeronQueues.close();
            finalWalService.close();
            finalAeron.close();
            driver.close();
        }));
        LOG.log(Level.INFO, "wal service listening: aeronDir={0} channel={1} orderSlots={2} "
                        + "orderSubmitWalStream={3} orderFreezeAckWalStream={4} "
                        + "insertStreams={5}~{6} updateStreams={7}~{8} accountSlots={9} "
                        + "accountFreezeWalStream={10} accountSettleWalStream={11} "
                        + "accountStreams={12}~{13} walDir={14} batchRecordsPerFile={15} "
                        + "commitIntervalMs={16} forceBatchRecords={17} ringCapacity={18} "
                        + "batchRecords={19} batchMaxWaitMs={20} orderBatchMaxWaitMs={21} "
                        + "freezeAckWatermark={22} freezeWatermark={23} settleWatermark={24}",
                aeronDir, settings.channel(),
                Integer.toString(settings.orderSlotCount()),
                Integer.toString(settings.orderSubmitWalStream()),
                Integer.toString(settings.orderFreezeAckWalStream()),
                Integer.toString(settings.orderInsertStream(0)),
                Integer.toString(settings.orderInsertStream(settings.orderSlotCount() - 1)),
                Integer.toString(settings.orderUpdateStream(0)),
                Integer.toString(settings.orderUpdateStream(settings.orderSlotCount() - 1)),
                Integer.toString(settings.accountSlotCount()),
                Integer.toString(settings.accountFreezeWalStream()),
                Integer.toString(settings.accountSettleWalStream()),
                Integer.toString(settings.accountRequestStream(0)),
                Integer.toString(settings.accountRequestStream(settings.accountSlotCount() - 1)),
                walDir.toAbsolutePath(), Integer.toString(batchRecordsPerFile),
                Long.toString(commitIntervalMillis), Integer.toString(forceBatchRecords),
                Integer.toString(ringCapacity),
                Integer.toString(batchRecords), Long.toString(batchMaxWaitMillis),
                Long.toString(orderBatchMaxWaitMillis),
                Integer.toString(freezeAckWatermark),
                Integer.toString(freezeWatermark),
                Integer.toString(settleWatermark));
        LOG.log(Level.INFO,
                "wal restart control listening: applyStreams={0}/{1} completeStreams={2}/{3} "
                        + "http=/wal/restart/apply,/wal/restart/complete (alias /wal/consumed)",
                Integer.toString(restartApplyQueryStream),
                Integer.toString(restartApplyReplyStream),
                Integer.toString(restartCompleteQueryStream),
                Integer.toString(restartCompleteReplyStream));
        new CountDownLatch(1).await();
    }
}
