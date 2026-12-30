package com.exchange.wal.aeron;

import static org.assertj.core.api.Assertions.assertThat;

import com.exchange.common.api.OrderRequest;
import com.exchange.common.api.WalConsumedModel;
import com.exchange.common.api.WalConsumedQueryResult;
import com.exchange.common.market.Side;
import com.exchange.common.routing.SlotRouter;
import com.exchange.common.rpc.AccountCommandCodec;
import com.exchange.common.rpc.FreezeAckBatchRecordCodec;
import com.exchange.common.rpc.FreezeBatchRecordCodec;
import com.exchange.common.rpc.OrderIngressCodec;
import com.exchange.transport.SlotStreamTopology;
import com.exchange.transport.aeron.AeronSupport;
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
 * 重启快照的 applied 水位必须来自 Account Slot 自己完成批次后的 FARC，而不是 WAL 上游
 * consumed 或共享 account consumer 解析的 FBRC/SBRC。
 */
class WalAppliedWatermarkTest {

    private static final String CHANNEL = "aeron:ipc";

    @TempDir
    Path tempDir;

    @Test
    void restartSnapshotUsesAppliedCompletionsInsteadOfWalConsumed() throws Exception {
        Path aeronDir = tempDir.resolve("aeron");
        Files.createDirectories(aeronDir);
        MediaDriver driver = MediaDriver.launch(new MediaDriver.Context()
                .aeronDirectoryName(aeronDir.toAbsolutePath().toString())
                .dirDeleteOnStart(true)
                .dirDeleteOnShutdown(true)
                .warnIfDirectoryExists(false));
        SlotStreamTopology topology = SlotStreamTopology.defaults();
        int orderSlot = SlotRouter.orderSlot(2, topology.orderSlotCount());
        int accountSlot = SlotRouter.accountSlot(100L, topology.accountSlotCount());
        try (Aeron aeron = AeronSupport.connect(aeronDir)) {
            Subscription orderInsertSub =
                    aeron.addSubscription(CHANNEL, topology.orderInsertStream(orderSlot));
            Subscription accountCommandSub =
                    aeron.addSubscription(CHANNEL, topology.accountRequestStream(accountSlot));
            WalService service = WalService.start(
                    aeron, CHANNEL, topology, tempDir.resolve("wal"));
            Publication submitWal = null;
            Publication accountFreezeWal = null;
            Publication orderFreezeAckWal = null;
            try {
                submitWal = aeron.addPublication(CHANNEL, topology.orderSubmitWalStream());
                accountFreezeWal = aeron.addPublication(
                        CHANNEL, topology.accountFreezeWalStream());
                orderFreezeAckWal = aeron.addPublication(
                        CHANNEL, topology.orderFreezeAckWalStream());
                offer(submitWal, OrderIngressCodec.encodeNewOrder(
                        11L,
                        new OrderRequest(
                                11L, 101L, 2, Side.BUY.code(), (byte) 0,
                                100L, 1L, "applied-gap", 1L)));
                offer(accountFreezeWal, AccountCommandCodec.encodeFreeze(
                        100L, 11L, 11L, 2, 0, 10L));
                await(() -> service.consumedSequence(
                                orderSlot, WalBatchRecord.TypeSource.ORDER_INSERT) == 1L
                        && service.consumedSequence(
                                accountSlot, WalConsumedMsgType.ACCOUNT) == 1L
                        && service.distributedSequence(
                                WalConsumedModel.ORDER_SLOT, orderSlot) == 1L
                        && service.distributedSequence(
                                WalConsumedModel.ACCOUNT_SLOT, accountSlot) == 1L);

                // WAL 上游已消费且已分发，但尚无业务完成确认：重启快照的 applied 必须为 0。
                WalConsumedQueryResult orderBefore =
                        service.requestRestart(WalConsumedModel.ORDER_SLOT, orderSlot);
                assertThat(orderBefore.sequence(
                        WalConsumedQueryResult.ORDER_INSERT_CONSUMED_SEQ)).isZero();
                assertThat(orderBefore.distributedSequence()).isEqualTo(1L);
                // WAL committed progress 独立于 applied：已消费/已分发但尚无业务完成确认。
                assertThat(orderBefore.walCommittedSequence()).isEqualTo(1L);
                WalConsumedQueryResult accountBefore =
                        service.requestRestart(WalConsumedModel.ACCOUNT_SLOT, accountSlot);
                assertThat(accountBefore.sequence(
                        WalConsumedQueryResult.ACCOUNT_CONSUMED_SEQ)).isZero();
                assertThat(accountBefore.distributedSequence()).isEqualTo(1L);
                assertThat(accountBefore.walCommittedSequence()).isEqualTo(1L);
                assertThat(service.consumedSequence(
                        orderSlot, WalBatchRecord.TypeSource.ORDER_INSERT)).isEqualTo(1L);
                assertThat(service.consumedSequence(
                        accountSlot, WalConsumedMsgType.ACCOUNT)).isEqualTo(1L);

                service.completeRestart(WalConsumedModel.ORDER_SLOT, orderSlot);
                service.completeRestart(WalConsumedModel.ACCOUNT_SLOT, accountSlot);
                assertThat(service.upstreamMessagesRunning()).isTrue();

                // FBRC 仍用于 freeze 水位，但不再由共享 account consumer 推进 Order applied。
                offer(accountFreezeWal, FreezeBatchRecordCodec.encode(orderSlot, 1L, 0));
                await(() -> service.accountConsumerStatsJson()
                        .contains("\"freezeBatchRecords\":1"));
                assertThat(service.appliedSequences(
                        WalConsumedModel.ORDER_SLOT, orderSlot)
                        .sequence(WalConsumedQueryResult.ORDER_INSERT_CONSUMED_SEQ)).isZero();

                // Account Slot 自己上报的 v2 FARC 才推进独立的 applied。
                offer(orderFreezeAckWal, FreezeAckBatchRecordCodec.encode(
                        accountSlot, 1L, 0,
                        List.of(new FreezeAckBatchRecordCodec.OrderApplied(
                                orderSlot, 1L, 0L))));
                // 重复/滞后确认不能把已记录的最大 applied 降回去。
                await(() -> service.appliedSequences(
                        WalConsumedModel.ACCOUNT_SLOT, accountSlot)
                        .sequence(WalConsumedQueryResult.ACCOUNT_CONSUMED_SEQ) == 1L);
                await(() -> service.appliedSequences(
                        WalConsumedModel.ORDER_SLOT, orderSlot)
                        .sequence(WalConsumedQueryResult.ORDER_INSERT_CONSUMED_SEQ) == 1L);
                LockSupport.parkNanos(100_000_000L);

                WalConsumedQueryResult orderAfter =
                        service.requestRestart(WalConsumedModel.ORDER_SLOT, orderSlot);
                assertThat(orderAfter.sequence(
                        WalConsumedQueryResult.ORDER_INSERT_CONSUMED_SEQ)).isEqualTo(1L);
                assertThat(orderAfter.distributedSequence()).isEqualTo(1L);
                assertThat(orderAfter.walCommittedSequence()).isEqualTo(1L);
                WalConsumedQueryResult accountAfter =
                        service.requestRestart(WalConsumedModel.ACCOUNT_SLOT, accountSlot);
                assertThat(accountAfter.sequence(
                        WalConsumedQueryResult.ACCOUNT_CONSUMED_SEQ)).isEqualTo(1L);
                assertThat(accountAfter.distributedSequence()).isEqualTo(1L);
                assertThat(accountAfter.walCommittedSequence()).isEqualTo(1L);
                service.completeRestart(WalConsumedModel.ORDER_SLOT, orderSlot);
                service.completeRestart(WalConsumedModel.ACCOUNT_SLOT, accountSlot);
            } finally {
                closeQuietly(orderFreezeAckWal);
                closeQuietly(accountFreezeWal);
                closeQuietly(submitWal);
                service.close();
                closeQuietly(accountCommandSub);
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
