package com.exchange.bootstrap;

import static org.assertj.core.api.Assertions.assertThat;

import com.exchange.account.partition.AccountPartitions;
import com.exchange.bootstrap.config.MarketRegistry;
import com.exchange.bootstrap.service.AeronAccountServer;
import com.exchange.bootstrap.service.AeronFundsFlowSink;
import com.exchange.bootstrap.service.AeronOrderServer;
import com.exchange.bootstrap.service.AeronSettings;
import com.exchange.bootstrap.service.WalRestartStartup;
import com.exchange.common.api.OrderRequest;
import com.exchange.common.api.WalConsumedModel;
import com.exchange.common.backup.InMemoryBackupAdminPort;
import com.exchange.common.history.HistorySink;
import com.exchange.common.market.Side;
import com.exchange.common.rpc.AccountCommandBatchCodec;
import com.exchange.common.rpc.AccountCommandCodec;
import com.exchange.common.rpc.FundsFlowBatchCodec;
import com.exchange.common.rpc.OrderIngressCodec;
import com.exchange.order.entrust.OrderService;
import com.exchange.transport.SlotStreamTopology;
import com.exchange.transport.aeron.AeronSupport;
import com.exchange.wal.aeron.WalService;
import com.exchange.wal.aeron.WalConsumedQueryServer;
import com.exchange.common.rpc.WalConsumedQueryCodec;
import com.exchange.wal.consumed.WalConsumedCommitLog;
import io.aeron.Aeron;
import io.aeron.FragmentAssembler;
import io.aeron.Publication;
import io.aeron.Subscription;
import io.aeron.driver.MediaDriver;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.agrona.concurrent.UnsafeBuffer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** 生产启动：先恢复状态并写出回放结果，再启动正常 Aeron 消费者。 */
class ProductionWalStartupRecoveryTest {

    private static final String CHANNEL = "aeron:ipc";

    @TempDir
    Path tempDir;

    @Test
    void orderStartupReplaysBeforeConsumersAndDrainsAlreadyDistributedIngress() throws Exception {
        Path aeronDir = tempDir.resolve("order-aeron");
        Files.createDirectories(aeronDir);
        MediaDriver driver = MediaDriver.launch(new MediaDriver.Context()
                .aeronDirectoryName(aeronDir.toAbsolutePath().toString())
                .dirDeleteOnStart(true)
                .dirDeleteOnShutdown(true)
                .warnIfDirectoryExists(false));
        SlotStreamTopology topology = SlotStreamTopology.defaults();
        AeronSettings settings = new AeronSettings(aeronDir, CHANNEL, topology);
        Path walRoot = tempDir.resolve("order-wal");
        AeronOrderServer server = null;
        Publication submit = null;
        Subscription[] accountIngress = null;
        WalService wal = null;
        WalConsumedQueryServer restartApply = null;
        WalConsumedQueryServer restartComplete = null;
        try (Aeron aeron = AeronSupport.connect(aeronDir)) {
            wal = WalService.start(aeron, CHANNEL, topology, walRoot);
            final WalService startedWal = wal;
            accountIngress = new Subscription[topology.accountSlotCount()];
            for (int slot = 0; slot < accountIngress.length; slot++) {
                // 回放会补出冻结命令；保留真实 WAL 的目标订阅，测试只关注 Order 消费生命周期。
                accountIngress[slot] = aeron.addSubscription(
                        CHANNEL, topology.accountRequestStream(slot));
            }
            restartApply = WalConsumedQueryServer.start(
                    aeron, CHANNEL,
                    WalConsumedQueryCodec.DEFAULT_QUERY_STREAM,
                    WalConsumedQueryCodec.DEFAULT_REPLY_STREAM,
                    wal);
            restartComplete = WalConsumedQueryServer.startForRestartCompletion(
                    aeron, CHANNEL,
                    WalConsumedQueryServer.DEFAULT_RESTART_COMPLETE_QUERY_STREAM,
                    WalConsumedQueryServer.DEFAULT_RESTART_COMPLETE_REPLY_STREAM,
                    wal);
            server = AeronOrderServer.create(
                    aeron,
                    settings,
                    Map.of(1, new OrderService.EngineSpec(1_024, 1_024, 0, 1)),
                    HistorySink.NOOP,
                    2);
            submit = aeron.addPublication(CHANNEL, topology.orderSubmitWalStream());
            await("order submit publication connected", submit::isConnected, 5_000L);
            offer(submit, OrderIngressCodec.encodeNewOrder(
                    1L,
                    new OrderRequest(
                            1L, 202L, 1, Side.SELL.code(), (byte) 0,
                            101L, 10L, "startup-replay", 1L)));
            await("WAL distributes order batch before the service starts",
                    () -> startedWal.distributedSequence(WalConsumedModel.ORDER_SLOT, 1) >= 1L,
                    5_000L);
            assertThat(WalConsumedCommitLog.last(walRoot).orderDistributed())
                    .containsExactly(0L, 1L);

            // 模拟 WAL 进程本身重启：distributed 必须从 consumed.commit 恢复，而不是归零。
            restartComplete.close();
            restartComplete = null;
            restartApply.close();
            restartApply = null;
            wal.close();
            wal = WalService.start(aeron, CHANNEL, topology, walRoot);
            restartApply = WalConsumedQueryServer.start(
                    aeron, CHANNEL,
                    WalConsumedQueryCodec.DEFAULT_QUERY_STREAM,
                    WalConsumedQueryCodec.DEFAULT_REPLY_STREAM,
                    wal);
            restartComplete = WalConsumedQueryServer.startForRestartCompletion(
                    aeron, CHANNEL,
                    WalConsumedQueryServer.DEFAULT_RESTART_COMPLETE_QUERY_STREAM,
                    WalConsumedQueryServer.DEFAULT_RESTART_COMPLETE_REPLY_STREAM,
                    wal);
            assertThat(wal.distributedSequence(WalConsumedModel.ORDER_SLOT, 1)).isEqualTo(1L);

            WalRestartStartup.recoverOrder(
                    aeron, CHANNEL, walRoot, new InMemoryBackupAdminPort(), server, 5_000L);

            // 回放已经把新单放回状态机，但正常消费线程此时仍未启动。
            assertThat(server.newOrderCount(1)).isEqualTo(1L);
            final AeronOrderServer startedServer = server;
            server.startAgents();
            await("Order consumer loop starts after restart completion",
                    () -> startedServer.pendingFreezeCount(1) == 1, 5_000L);
            TestAwait.sleep(100L);
            // 原先已分发到入口 Aeron 队列的同一条消息已被清掉，不会在正式消费时再执行一次。
            assertThat(server.newOrderCount(1)).isEqualTo(1L);
            assertThat(server.pendingFreezeCount(1)).isEqualTo(1);
            assertThat(WalConsumedCommitLog.last(walRoot)).isNotNull();
            assertThat(WalConsumedCommitLog.last(walRoot).progress())
                    .anyMatch(progress -> progress.slotSource() == 1
                            && progress.msgType() == com.exchange.wal.consumed.WalConsumedMsgType
                                    .ORDER_INSERT
                            && progress.sequence() == 1L);
        } finally {
            if (server != null) {
                server.close();
            }
            if (submit != null) {
                submit.close();
            }
            if (accountIngress != null) {
                for (Subscription subscription : accountIngress) {
                    subscription.close();
                }
            }
            if (wal != null) {
                wal.close();
            }
            if (restartComplete != null) {
                restartComplete.close();
            }
            if (restartApply != null) {
                restartApply.close();
            }
            driver.close();
        }
    }

    @Test
    void accountStartupReplaysDepositBeforeConsumersWithoutApplyingQueuedDuplicate()
            throws Exception {
        Path aeronDir = tempDir.resolve("account-aeron");
        Files.createDirectories(aeronDir);
        MediaDriver driver = MediaDriver.launch(new MediaDriver.Context()
                .aeronDirectoryName(aeronDir.toAbsolutePath().toString())
                .dirDeleteOnStart(true)
                .dirDeleteOnShutdown(true)
                .warnIfDirectoryExists(false));
        SlotStreamTopology topology = SlotStreamTopology.defaults();
        AeronSettings settings = new AeronSettings(aeronDir, CHANNEL, topology);
        Path walRoot = tempDir.resolve("account-wal");
        AeronAccountServer server = null;
        Publication settleWal = null;
        Subscription adminAcks = null;
        Publication fundsFlowPublication = null;
        Subscription fundsFlowSubscription = null;
        AeronFundsFlowSink[] fundsFlowSinks = null;
        WalService wal = null;
        WalConsumedQueryServer restartApply = null;
        WalConsumedQueryServer restartComplete = null;
        try (Aeron aeron = AeronSupport.connect(aeronDir)) {
            wal = WalService.start(aeron, CHANNEL, topology, walRoot);
            final WalService startedWal = wal;
            restartApply = WalConsumedQueryServer.start(
                    aeron, CHANNEL,
                    WalConsumedQueryCodec.DEFAULT_QUERY_STREAM,
                    WalConsumedQueryCodec.DEFAULT_REPLY_STREAM,
                    wal);
            restartComplete = WalConsumedQueryServer.startForRestartCompletion(
                    aeron, CHANNEL,
                    WalConsumedQueryServer.DEFAULT_RESTART_COMPLETE_QUERY_STREAM,
                    WalConsumedQueryServer.DEFAULT_RESTART_COMPLETE_REPLY_STREAM,
                    wal);
            fundsFlowPublication = aeron.addPublication(
                    CHANNEL, topology.accountFundsStream());
            fundsFlowSubscription = aeron.addSubscription(
                    CHANNEL, topology.accountFundsStream());
            fundsFlowSinks = new AeronFundsFlowSink[2];
            for (int slot = 0; slot < fundsFlowSinks.length; slot++) {
                fundsFlowSinks[slot] = new AeronFundsFlowSink(fundsFlowPublication, slot);
            }
            final AeronFundsFlowSink[] startedFundsFlowSinks = fundsFlowSinks;
            AccountPartitions accounts = new AccountPartitions(
                    2, 2, slot -> startedFundsFlowSinks[slot]);
            server = AeronAccountServer.create(
                    aeron,
                    settings,
                    accounts,
                    MarketRegistry.of(List.of("BTC", "USDT"), List.of("BTC-USDT")));
            settleWal = aeron.addPublication(CHANNEL, topology.accountSettleWalStream());
            await("account settle-WAL publication connected", settleWal::isConnected, 5_000L);
            adminAcks = aeron.addSubscription(
                    CHANNEL, topology.accountReplyStream(1));
            offer(settleWal, AccountCommandBatchCodec.encode(List.of(
                    AccountCommandCodec.encodeDeposit(1L, 101L, 1, 500L))));
            await("WAL distributes account batch before the service starts",
                    () -> startedWal.distributedSequence(WalConsumedModel.ACCOUNT_SLOT, 1) >= 1L,
                    5_000L);

            WalRestartStartup.recoverAccount(
                    aeron, CHANNEL, walRoot, new InMemoryBackupAdminPort(), server, 5_000L);

            assertThat(accounts.account(101L).available(1)).isEqualTo(500L);
            assertThat(server.handledCount(1)).isEqualTo(1L);
            final Subscription startedFundsFlowSubscription = fundsFlowSubscription;
            List<FundsFlowBatchCodec.Batch> fundsFlowBatches = new ArrayList<>();
            FragmentAssembler fundsFlowAssembler = new FragmentAssembler(
                    (buffer, offset, length, header) -> fundsFlowBatches.add(
                            FundsFlowBatchCodec.decode(bytes(buffer, offset, length))));
            await("replayed funds flow is written after WAL completion",
                    () -> {
                        startedFundsFlowSubscription.poll(fundsFlowAssembler, 10);
                        return !fundsFlowBatches.isEmpty();
                    }, 5_000L);
            assertThat(fundsFlowBatches).hasSize(1);
            assertThat(fundsFlowBatches.get(0).slot()).isEqualTo(1);
            assertThat(fundsFlowBatches.get(0).records()).hasSize(1);
            server.startAgents();
            TestAwait.sleep(100L);
            assertThat(accounts.account(101L).available(1)).isEqualTo(500L);
            assertThat(server.handledCount(1)).isEqualTo(1L);
            assertThat(server.depositCount(1)).isEqualTo(1L);
        } finally {
            if (server != null) {
                server.close();
            }
            if (adminAcks != null) {
                adminAcks.close();
            }
            if (fundsFlowSubscription != null) {
                fundsFlowSubscription.close();
            }
            if (fundsFlowPublication != null) {
                fundsFlowPublication.close();
            }
            if (fundsFlowSinks != null) {
                for (AeronFundsFlowSink sink : fundsFlowSinks) {
                    sink.close();
                }
            }
            if (settleWal != null) {
                settleWal.close();
            }
            if (wal != null) {
                wal.close();
            }
            if (restartComplete != null) {
                restartComplete.close();
            }
            if (restartApply != null) {
                restartApply.close();
            }
            driver.close();
        }
    }

    private static void offer(Publication publication, byte[] payload) {
        UnsafeBuffer buffer = new UnsafeBuffer(payload);
        long deadline = System.nanoTime() + 5_000_000_000L;
        while (System.nanoTime() < deadline) {
            if (publication.offer(buffer, 0, payload.length) >= 0L) {
                return;
            }
            TestAwait.sleep(1L);
        }
        throw new AssertionError("timed out offering Aeron payload");
    }

    private static byte[] bytes(org.agrona.DirectBuffer buffer, int offset, int length) {
        byte[] bytes = new byte[length];
        buffer.getBytes(offset, bytes);
        return bytes;
    }

    private static void await(String description, Condition condition, long timeoutMillis) {
        long deadline = System.nanoTime() + timeoutMillis * 1_000_000L;
        while (System.nanoTime() < deadline) {
            if (condition.test()) {
                return;
            }
            TestAwait.sleep(2L);
        }
        throw new AssertionError("timeout waiting for " + description);
    }

    @FunctionalInterface
    private interface Condition {
        boolean test();
    }
}
