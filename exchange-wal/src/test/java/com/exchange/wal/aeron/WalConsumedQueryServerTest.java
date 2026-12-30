package com.exchange.wal.aeron;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.exchange.common.api.OrderRequest;
import com.exchange.common.api.WalConsumedModel;
import com.exchange.common.api.WalConsumedQueryResult;
import com.exchange.common.market.Side;
import com.exchange.common.routing.SlotRouter;
import com.exchange.common.rpc.AccountCommandCodec;
import com.exchange.common.rpc.FreezeAckBatchRecordCodec;
import com.exchange.common.rpc.OrderIngressCodec;
import com.exchange.common.rpc.SettleAckBatchRecordCodec;
import com.exchange.common.rpc.WalConsumedQueryCodec;
import com.exchange.transport.SlotStreamTopology;
import com.exchange.transport.aeron.AeronSupport;
import com.exchange.transport.aeron.WalConsumedQueryClient;
import com.exchange.wal.MessageWalKind;
import com.exchange.wal.MessageWalReader;
import com.exchange.wal.WalBatchRecord;
import com.exchange.wal.consumed.WalConsumedMsgType;
import io.aeron.Aeron;
import io.aeron.Publication;
import io.aeron.Subscription;
import io.aeron.driver.MediaDriver;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.locks.LockSupport;
import java.util.function.BooleanSupplier;
import org.agrona.concurrent.UnsafeBuffer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * WAL 重启控制：真实 Aeron 请求/应答下，申请关闸等待消费收口，完成通知按 model+slot
 * 消除重启待办后才重新开放上游消费；请求参数与响应仍是原 consumed 查询格式。
 */
class WalConsumedQueryServerTest {

    private static final String CHANNEL = "aeron:ipc";
    private static final long PAUSE_OBSERVATION_NANOS = 200_000_000L;

    @TempDir
    Path tempDir;

    @Test
    void restartRequestClosesGateAndCompletionReopensOverAeron() throws Exception {
        Path aeronDir = tempDir.resolve("aeron");
        Files.createDirectories(aeronDir);
        MediaDriver driver = MediaDriver.launch(new MediaDriver.Context()
                .aeronDirectoryName(aeronDir.toAbsolutePath().toString())
                .dirDeleteOnStart(true)
                .dirDeleteOnShutdown(true)
                .warnIfDirectoryExists(false));
        SlotStreamTopology topology = SlotStreamTopology.defaults();
        Path walRoot = tempDir.resolve("wal");
        int orderSlot = SlotRouter.orderSlot(2, topology.orderSlotCount());
        int accountSlot = SlotRouter.accountSlot(100L, topology.accountSlotCount());
        assertThat(orderSlot).isZero();
        assertThat(accountSlot).isZero();
        try (Aeron aeron = AeronSupport.connect(aeronDir)) {
            Subscription orderInsertSub =
                    aeron.addSubscription(CHANNEL, topology.orderInsertStream(orderSlot));
            Subscription orderUpdateSub =
                    aeron.addSubscription(CHANNEL, topology.orderUpdateStream(orderSlot));
            Subscription accountCommandSub =
                    aeron.addSubscription(CHANNEL, topology.accountRequestStream(accountSlot));
            WalService service = WalService.start(aeron, CHANNEL, topology, walRoot);
            WalConsumedQueryServer applyServer = null;
            WalConsumedQueryServer completeServer = null;
            WalConsumedQueryClient applyClient = null;
            WalConsumedQueryClient completeClient = null;
            Publication submitWal = null;
            Publication orderFreezeAckWal = null;
            Publication settleAckWal = null;
            Publication accountFreezeWal = null;
            try {
                applyServer = WalConsumedQueryServer.start(
                        aeron, CHANNEL,
                        WalConsumedQueryCodec.DEFAULT_QUERY_STREAM,
                        WalConsumedQueryCodec.DEFAULT_REPLY_STREAM,
                        service);
                completeServer = WalConsumedQueryServer.startForRestartCompletion(
                        aeron, CHANNEL,
                        WalConsumedQueryServer.DEFAULT_RESTART_COMPLETE_QUERY_STREAM,
                        WalConsumedQueryServer.DEFAULT_RESTART_COMPLETE_REPLY_STREAM,
                        service);
                applyClient = WalConsumedQueryClient.open(
                        aeron, CHANNEL,
                        WalConsumedQueryCodec.DEFAULT_QUERY_STREAM,
                        WalConsumedQueryCodec.DEFAULT_REPLY_STREAM,
                        3_000L);
                completeClient = WalConsumedQueryClient.open(
                        aeron, CHANNEL,
                        WalConsumedQueryServer.DEFAULT_RESTART_COMPLETE_QUERY_STREAM,
                        WalConsumedQueryServer.DEFAULT_RESTART_COMPLETE_REPLY_STREAM,
                        3_000L);

                assertThat(service.upstreamMessagesRunning()).isTrue();
                assertThatThrownBy(() -> service.requestRestart(
                        WalConsumedModel.ORDER_SLOT, topology.orderSlotCount()))
                        .isInstanceOf(IllegalArgumentException.class);
                assertThat(service.upstreamMessagesRunning()).isTrue();

                // 首次重启申请：参数/响应仍是原 model+slot 与 consumed 字段，但此刻关闸。
                WalConsumedQueryResult orderApply = applyClient.queryOrderSlot(orderSlot);
                assertThat(orderApply.model()).isEqualTo(WalConsumedModel.ORDER_SLOT);
                assertThat(orderApply.slot()).isEqualTo(orderSlot);
                assertThat(orderApply.sequences()).containsOnlyKeys(
                        WalConsumedQueryResult.ORDER_INSERT_CONSUMED_SEQ,
                        WalConsumedQueryResult.ORDER_UPDATE_CONSUMED_SEQ,
                        WalConsumedQueryResult.ORDER_CANCEL_CONSUMED_SEQ,
                        WalConsumedQueryResult.ORDER_FREEZE_ACK_CONSUMED_SEQ,
                        WalConsumedQueryResult.ORDER_DISTRIBUTED_SEQ,
                        WalConsumedQueryResult.WAL_COMMITTED_SEQ);
                assertThat(orderApply.sequences().values()).containsOnly(0L);
                assertThat(orderApply.distributedSequence()).isZero();
                assertThat(service.distributedSequence(
                        WalConsumedModel.ORDER_SLOT, orderSlot)).isZero();
                assertThat(service.upstreamMessagesRunning()).isFalse();

                // 上游流由所有 Slot 共用，申请任一目标都关闭全局消费闸门。
                submitWal = aeron.addPublication(CHANNEL, topology.orderSubmitWalStream());
                offer(submitWal, OrderIngressCodec.encodeNewOrder(
                        1L,
                        new OrderRequest(
                                1L, 101L, 2, Side.BUY.code(), (byte) 0,
                                100L, 1L, "restart-a", 1L)));
                accountFreezeWal = aeron.addPublication(
                        CHANNEL, topology.accountFreezeWalStream());
                orderFreezeAckWal = aeron.addPublication(
                        CHANNEL, topology.orderFreezeAckWalStream());
                offer(accountFreezeWal, AccountCommandCodec.encodeFreeze(
                        100L, 1L, 1L, 2, 0, 10L));
                LockSupport.parkNanos(PAUSE_OBSERVATION_NANOS);
                assertThat(service.orderSequence(orderSlot)).isZero();
                assertThat(service.consumedSequence(
                        orderSlot, WalBatchRecord.TypeSource.ORDER_INSERT)).isZero();
                assertThat(service.accountSequence(accountSlot)).isZero();
                assertThat(service.consumedSequence(
                        accountSlot, WalConsumedMsgType.ACCOUNT)).isZero();

                // 重启完成：对应目标消除后才开闸，暂停期间到达的消息恢复消费。
                WalConsumedQueryResult orderCompleted =
                        completeClient.queryOrderSlot(orderSlot);
                assertThat(orderCompleted.model()).isEqualTo(WalConsumedModel.ORDER_SLOT);
                assertThat(orderCompleted.slot()).isEqualTo(orderSlot);
                assertThat(service.upstreamMessagesRunning()).isTrue();
                await(() -> service.consumedSequence(
                        orderSlot, WalBatchRecord.TypeSource.ORDER_INSERT) == 1L
                        && service.consumedSequence(
                                accountSlot, WalConsumedMsgType.ACCOUNT) == 1L
                        && service.distributedSequence(
                                WalConsumedModel.ORDER_SLOT, orderSlot) == 1L
                        && service.distributedSequence(
                                WalConsumedModel.ACCOUNT_SLOT, accountSlot) == 1L);
                // FARC 由 Account Slot 自己上报独立的 Order 来源 applied。
                offer(orderFreezeAckWal, FreezeAckBatchRecordCodec.encode(
                        accountSlot, 1L, 0,
                        List.of(new FreezeAckBatchRecordCodec.OrderApplied(
                                orderSlot, 1L, 0L))));
                await(() -> service.appliedSequences(
                                WalConsumedModel.ORDER_SLOT, orderSlot)
                                .sequence(WalConsumedQueryResult.ORDER_INSERT_CONSUMED_SEQ)
                        == 1L
                        && service.appliedSequences(
                                WalConsumedModel.ACCOUNT_SLOT, accountSlot)
                                .sequence(WalConsumedQueryResult.ACCOUNT_CONSUMED_SEQ)
                        == 1L);

                // 重启 Account Slot：仍影响共享入口，但完成通知只解除该目标的待办。
                WalConsumedQueryResult accountApply =
                        applyClient.queryAccountSlot(accountSlot);
                assertThat(accountApply.model()).isEqualTo(WalConsumedModel.ACCOUNT_SLOT);
                assertThat(accountApply.sequence(
                        WalConsumedQueryResult.ACCOUNT_CONSUMED_SEQ)).isEqualTo(1L);
                assertThat(accountApply.sequence(
                        WalConsumedQueryResult.ACCOUNT_DISTRIBUTED_SEQ)).isEqualTo(1L);
                assertThat(service.upstreamMessagesRunning()).isFalse();
                offer(submitWal, OrderIngressCodec.encodeNewOrder(
                        2L,
                        new OrderRequest(
                                2L, 101L, 2, Side.SELL.code(), (byte) 0,
                                101L, 1L, "restart-b", 1L)));
                offer(accountFreezeWal, AccountCommandCodec.encodeFreeze(
                        100L, 2L, 2L, 2, 0, 10L));
                LockSupport.parkNanos(PAUSE_OBSERVATION_NANOS);
                assertThat(service.consumedSequence(
                        orderSlot, WalBatchRecord.TypeSource.ORDER_INSERT)).isEqualTo(1L);
                assertThat(service.consumedSequence(
                        accountSlot, WalConsumedMsgType.ACCOUNT)).isEqualTo(1L);

                completeClient.queryAccountSlot(accountSlot);
                assertThat(service.upstreamMessagesRunning()).isTrue();
                await(() -> service.consumedSequence(
                        orderSlot, WalBatchRecord.TypeSource.ORDER_INSERT) == 2L
                        && service.consumedSequence(
                                accountSlot, WalConsumedMsgType.ACCOUNT) == 2L
                        && service.distributedSequence(
                                WalConsumedModel.ORDER_SLOT, orderSlot) == 2L
                        && service.distributedSequence(
                                WalConsumedModel.ACCOUNT_SLOT, accountSlot) == 2L);
                offer(orderFreezeAckWal, FreezeAckBatchRecordCodec.encode(
                        accountSlot, 2L, 0,
                        List.of(new FreezeAckBatchRecordCodec.OrderApplied(
                                orderSlot, 2L, 0L))));
                await(() -> service.appliedSequences(
                                WalConsumedModel.ORDER_SLOT, orderSlot)
                                .sequence(WalConsumedQueryResult.ORDER_INSERT_CONSUMED_SEQ)
                        == 2L
                        && service.appliedSequences(
                                WalConsumedModel.ACCOUNT_SLOT, accountSlot)
                                .sequence(WalConsumedQueryResult.ACCOUNT_CONSUMED_SEQ)
                        == 2L);

                // Order update / settle ack 上游同属消费闸门：暂停时不推进，完成后才推进。
                WalConsumedQueryResult applyForUpdate =
                        applyClient.queryOrderSlot(orderSlot);
                assertThat(applyForUpdate.sequence(
                        WalConsumedQueryResult.ORDER_INSERT_CONSUMED_SEQ)).isEqualTo(2L);
                assertThat(applyForUpdate.sequence(
                        WalConsumedQueryResult.ORDER_DISTRIBUTED_SEQ)).isEqualTo(2L);
                // 重启申请返回前，已分发批次必须已经可由 WAL 文件读取，回放才能到该水位。
                assertThat(new MessageWalReader(
                        walRoot, MessageWalKind.ORDER, orderSlot)
                        .readAll()
                        .lastSequence())
                        .isGreaterThanOrEqualTo(applyForUpdate.distributedSequence());
                assertThat(service.upstreamMessagesRunning()).isFalse();
                offer(orderFreezeAckWal, OrderIngressCodec.encodeFreezeAck(
                        1L, 1L, 101L, 2, (byte) 0, accountSlot));
                settleAckWal = aeron.addPublication(
                        CHANNEL, topology.orderSettleAckStream());
                offer(settleAckWal, SettleAckBatchRecordCodec.encode(List.of(
                        new SettleAckBatchRecordCodec.Entry(
                                orderSlot,
                                SettleAckBatchRecordCodec.MsgType.CANCEL,
                                5L),
                        new SettleAckBatchRecordCodec.Entry(
                                orderSlot,
                                SettleAckBatchRecordCodec.MsgType.FREEZE_ACK,
                                5L))));
                LockSupport.parkNanos(PAUSE_OBSERVATION_NANOS);
                assertThat(service.consumedSequence(
                        orderSlot, WalBatchRecord.TypeSource.ORDER_UPDATE)).isZero();
                assertThat(service.settleAckMessages()).isZero();
                assertThat(service.consumedSequence(
                        orderSlot, WalConsumedMsgType.ORDER_CANCEL)).isZero();
                assertThat(service.consumedSequence(
                        orderSlot, WalConsumedMsgType.ORDER_FREEZE_ACK)).isZero();

                completeClient.queryOrderSlot(orderSlot);
                assertThat(service.upstreamMessagesRunning()).isTrue();
                await(() -> service.consumedSequence(
                        orderSlot, WalBatchRecord.TypeSource.ORDER_UPDATE) == 3L
                        && service.consumedSequence(
                                orderSlot, WalConsumedMsgType.ORDER_CANCEL) == 5L
                        && service.consumedSequence(
                                orderSlot, WalConsumedMsgType.ORDER_FREEZE_ACK) == 5L);
                // Account Slot 独立的 update applied 同样由其 FARC 上报。
                offer(orderFreezeAckWal, FreezeAckBatchRecordCodec.encode(
                        accountSlot, 2L, 0,
                        List.of(new FreezeAckBatchRecordCodec.OrderApplied(
                                orderSlot, 2L, 3L))));
                await(() -> service.appliedSequences(
                        WalConsumedModel.ORDER_SLOT, orderSlot)
                                .sequence(WalConsumedQueryResult.ORDER_UPDATE_CONSUMED_SEQ)
                        == 3L);
                WalConsumedQueryResult applied =
                        service.appliedSequences(WalConsumedModel.ORDER_SLOT, orderSlot);
                assertThat(applied.sequence(
                        WalConsumedQueryResult.ORDER_INSERT_CONSUMED_SEQ)).isEqualTo(2L);
                assertThat(applied.distributedSequence()).isEqualTo(3L);

                // 只读快照保留给观测使用，不改变重启闸门；响应字段与实际通道一致。
                WalConsumedQueryResult snapshot =
                        service.consumedSequences(WalConsumedModel.ACCOUNT_SLOT, accountSlot);
                assertThat(snapshot.sequence(
                        WalConsumedQueryResult.ACCOUNT_CONSUMED_SEQ)).isEqualTo(2L);
                assertThat(service.upstreamMessagesRunning()).isTrue();
            } finally {
                closeQuietly(accountFreezeWal);
                closeQuietly(settleAckWal);
                closeQuietly(orderFreezeAckWal);
                closeQuietly(submitWal);
                closeQuietly(completeClient);
                closeQuietly(applyClient);
                closeQuietly(completeServer);
                closeQuietly(applyServer);
                service.close();
                closeQuietly(accountCommandSub);
                closeQuietly(orderUpdateSub);
                closeQuietly(orderInsertSub);
            }
        } finally {
            driver.close();
        }
    }

    private static void offer(Publication publication, byte[] payload) {
        UnsafeBuffer buffer = new UnsafeBuffer(payload);
        long deadline = System.nanoTime() + 3_000_000_000L;
        while (true) {
            long result = publication.offer(buffer, 0, payload.length);
            if (result >= 0L) {
                return;
            }
            if (System.nanoTime() > deadline) {
                throw new IllegalStateException(
                        "offer timeout: stream=" + publication.streamId() + " result=" + result);
            }
            LockSupport.parkNanos(100_000L);
        }
    }

    private static void await(BooleanSupplier condition) {
        long deadline = System.nanoTime() + 5_000_000_000L;
        while (!condition.getAsBoolean()) {
            if (System.nanoTime() > deadline) {
                throw new AssertionError("condition not met within 5000ms");
            }
            Thread.onSpinWait();
        }
    }

    private static void closeQuietly(AutoCloseable closeable) {
        if (closeable == null) {
            return;
        }
        try {
            closeable.close();
        } catch (Exception ignored) {
            // best effort in test cleanup
        }
    }
}
