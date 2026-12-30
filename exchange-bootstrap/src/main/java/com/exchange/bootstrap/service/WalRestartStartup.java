package com.exchange.bootstrap.service;

import com.exchange.common.backup.BackupAdminPort;
import com.exchange.common.backup.BackupModule;
import com.exchange.common.api.WalConsumedModel;
import com.exchange.wal.restart.AeronWalRestartControl;
import com.exchange.wal.restart.WalRestartReplayer;
import io.aeron.Aeron;
import java.nio.file.Path;
import java.util.List;

/**
 * Order/Account 生产启动的 WAL 重启回放接线。
 *
 * <p>调用前服务已经创建 Aeron 资源但还没有启动消费线程；调用完成后调用方才能
 * {@code startAgents()}。每个 Slot 都严格走
 * {@link WalRestartReplayer}：申请重启 → 选备份/恢复状态 → 回放到 WAL committed progress →
 * 清空入口旧消息 → 通知 WAL 完成 → 写出本地暂存的 Aeron 消息。只有暂存消息全部写成功，
 * 本方法才返回。</p>
 */
public final class WalRestartStartup {

    private static final System.Logger LOG =
            System.getLogger(WalRestartStartup.class.getName());

    private WalRestartStartup() {
    }

    /**
     * 启动恢复开始前确认 admin 备份接口可用。查询必须在向 WAL 申请重启之前完成探测，
     * 否则备份接口暂时不可达会留下已关闭但无法继续恢复的 WAL 闸门。
     *
     * @return 接口在等待期内是否可用；不可用时由调用方决定 fail-fast
     */
    public static boolean awaitBackupAdmin(
            BackupAdminPort admin, BackupModule module, long waitMillis) {
        long deadline = System.nanoTime() + Math.max(0L, waitMillis) * 1_000_000L;
        while (true) {
            try {
                admin.listRecords(module, 0, 0L, 0L, 1);
                return true;
            } catch (IllegalStateException e) {
                if (System.nanoTime() >= deadline) {
                    LOG.log(System.Logger.Level.ERROR,
                            "admin backup interface is not ready for " + module.code()
                                    + " startup recovery", e);
                    return false;
                }
                try {
                    Thread.sleep(500L);
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                    throw new IllegalStateException(
                            "interrupted waiting for admin backup interface", interrupted);
                }
            }
        }
    }

    /** 在启动 Order 消费线程之前恢复全部 Order Slot。 */
    public static void recoverOrder(
            Aeron aeron,
            String channel,
            Path walRoot,
            BackupAdminPort admin,
            AeronOrderServer server,
            long queryTimeoutMillis) {
        try (AeronWalRestartControl control =
                     AeronWalRestartControl.open(aeron, channel, queryTimeoutMillis)) {
            // 先把本服务的全部 Slot 登记为待重启，保证任意 Slot 的完成通知都不会提前
            // 重新开放 WAL；否则两个 Slot 的恢复间隙里新分发再被下一次 clearIngressQueues
            // 清掉的消息不属于任何一次回放，会丢失。replay() 内的重复申请是幂等的。
            for (int slot = 0; slot < server.slotCount(); slot++) {
                control.requestRestart(WalConsumedModel.ORDER_SLOT, slot);
            }
            for (int slot = 0; slot < server.slotCount(); slot++) {
                WalRestartReplayer<AeronReplayOutput> replayer =
                        new WalRestartReplayer<>(
                                control,
                                admin,
                                BackupModule.ORDER,
                                slot,
                                walRoot,
                                server.recoveryTarget(slot),
                                server::clearIngressQueues,
                                output -> server.flushRecoveredOutputs(List.of(output)));
                WalRestartReplayer.Result result = replayer.replay();
                LOG.log(System.Logger.Level.INFO,
                        "order startup replay completed: slot={0} applied={1} "
                                + "distributed={2} committed={3} backup={4} replayedBatches={5} "
                                + "bufferedOutputs={6} flushedOutputs={7}",
                        Integer.toString(slot),
                        Long.toString(result.consumedSeq()),
                        Long.toString(result.distributedSeq()),
                        Long.toString(result.committedSeq()),
                        Long.toString(result.backupSeq()),
                        Integer.toString(result.replayedBatches()),
                        Integer.toString(result.bufferedOutputs()),
                        Integer.toString(result.flushedOutputs()));
            }
        }
    }

    /** 在启动 Account 消费线程之前恢复全部 Account Slot。 */
    public static void recoverAccount(
            Aeron aeron,
            String channel,
            Path walRoot,
            BackupAdminPort admin,
            AeronAccountServer server,
            long queryTimeoutMillis) {
        try (AeronWalRestartControl control =
                     AeronWalRestartControl.open(aeron, channel, queryTimeoutMillis)) {
            // 同 Order：全部 Slot 先统一关闸，最后一个完成通知才会重新开放消费。
            for (int slot = 0; slot < server.slotCount(); slot++) {
                control.requestRestart(WalConsumedModel.ACCOUNT_SLOT, slot);
            }
            for (int slot = 0; slot < server.slotCount(); slot++) {
                WalRestartReplayer<AeronReplayOutput> replayer =
                        new WalRestartReplayer<>(
                                control,
                                admin,
                                BackupModule.ACCOUNT,
                                slot,
                                walRoot,
                                server.recoveryTarget(slot),
                                server::clearIngressQueues,
                                output -> server.flushRecoveredOutputs(List.of(output)));
                WalRestartReplayer.Result result = replayer.replay();
                LOG.log(System.Logger.Level.INFO,
                        "account startup replay completed: slot={0} applied={1} "
                                + "distributed={2} committed={3} backup={4} replayedBatches={5} "
                                + "bufferedOutputs={6} flushedOutputs={7}",
                        Integer.toString(slot),
                        Long.toString(result.consumedSeq()),
                        Long.toString(result.distributedSeq()),
                        Long.toString(result.committedSeq()),
                        Long.toString(result.backupSeq()),
                        Integer.toString(result.replayedBatches()),
                        Integer.toString(result.bufferedOutputs()),
                        Integer.toString(result.flushedOutputs()));
            }
        }
    }
}
