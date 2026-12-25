package com.exchange.wal.aeron;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.exchange.common.api.OrderRequest;
import com.exchange.common.api.WalConsumedModel;
import com.exchange.common.api.WalConsumedQueryResult;
import com.exchange.common.market.Side;
import com.exchange.common.routing.SlotRouter;
import com.exchange.common.rpc.AccountCommandCodec;
import com.exchange.common.rpc.OrderIngressCodec;
import com.exchange.transport.SlotStreamTopology;
import com.exchange.transport.aeron.AeronSupport;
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
import java.util.concurrent.locks.LockSupport;
import java.util.function.BooleanSupplier;
import org.agrona.concurrent.UnsafeBuffer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** WAL 上游消费闸门：默认/初始化状态、多目标重启待办、幂等完成与暂停期间不消费。 */
class WalRestartGateTest {

    private static final String CHANNEL = "aeron:ipc";
    private static final long PAUSE_OBSERVATION_NANOS = 200_000_000L;

    @TempDir
    Path tempDir;

    @Test
    void keepsGateClosedUntilEveryRequestedTargetCompletes() throws Exception {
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
            try {
                // WAL 初始化完成后才自动打开上游消费；启动返回时已为 true。
                assertThat(service.upstreamMessagesRunning()).isTrue();
                assertThatThrownBy(() -> service.requestRestart(
                        WalConsumedModel.ORDER_SLOT, topology.orderSlotCount()))
                        .isInstanceOf(IllegalArgumentException.class);
                assertThat(service.upstreamMessagesRunning()).isTrue();

                WalConsumedQueryResult orderApply =
                        service.requestRestart(WalConsumedModel.ORDER_SLOT, orderSlot);
                assertThat(orderApply.sequence(
                        WalConsumedQueryResult.ORDER_INSERT_CONSUMED_SEQ)).isZero();
                assertThat(service.upstreamMessagesRunning()).isFalse();
                service.requestRestart(WalConsumedModel.ORDER_SLOT, orderSlot);
                service.requestRestart(WalConsumedModel.ACCOUNT_SLOT, accountSlot);
                assertThat(service.upstreamMessagesRunning()).isFalse();

                // 只完成其中一个目标（或提交未申请的合法目标）不能提前开闸。
                service.completeRestart(WalConsumedModel.ORDER_SLOT, orderSlot);
                assertThat(service.upstreamMessagesRunning()).isFalse();
                int otherOrderSlot = (orderSlot + 1) % topology.orderSlotCount();
                service.completeRestart(WalConsumedModel.ORDER_SLOT, otherOrderSlot);
                assertThat(service.upstreamMessagesRunning()).isFalse();

                submitWal = aeron.addPublication(CHANNEL, topology.orderSubmitWalStream());
                offer(submitWal, OrderIngressCodec.encodeNewOrder(
                        11L,
                        new OrderRequest(
                                11L, 101L, 2, Side.BUY.code(), (byte) 0,
                                100L, 1L, "gate-a", 1L)));
                accountFreezeWal = aeron.addPublication(
                        CHANNEL, topology.accountFreezeWalStream());
                offer(accountFreezeWal, AccountCommandCodec.encodeFreeze(
                        100L, 11L, 11L, 2, 0, 10L));
                LockSupport.parkNanos(PAUSE_OBSERVATION_NANOS);
                assertThat(service.orderSequence(orderSlot)).isZero();
                assertThat(service.accountSequence(accountSlot)).isZero();
                assertThat(service.consumedSequence(
                        orderSlot, WalBatchRecord.TypeSource.ORDER_INSERT)).isZero();
                assertThat(service.consumedSequence(
                        accountSlot, WalConsumedMsgType.ACCOUNT)).isZero();

                service.completeRestart(WalConsumedModel.ACCOUNT_SLOT, accountSlot);
                assertThat(service.upstreamMessagesRunning()).isTrue();
                await(() -> service.consumedSequence(
                        orderSlot, WalBatchRecord.TypeSource.ORDER_INSERT) == 1L
                        && service.consumedSequence(
                                accountSlot, WalConsumedMsgType.ACCOUNT) == 1L);

                // 完成通知重复到达是幂等的，不会错误影响已经恢复的消费状态。
                WalConsumedQueryResult completed =
                        service.completeRestart(WalConsumedModel.ACCOUNT_SLOT, accountSlot);
                assertThat(completed.sequence(
                        WalConsumedQueryResult.ACCOUNT_CONSUMED_SEQ)).isZero();
                // WAL 上游 consumed 已到 1，但没有 FARC 完成确认，重启响应 applied 仍为 0。
                assertThat(service.upstreamMessagesRunning()).isTrue();
            } finally {
                closeQuietly(accountFreezeWal);
                closeQuietly(submitWal);
                service.close();
                assertThat(service.upstreamMessagesRunning()).isFalse();
                closeQuietly(accountCommandSub);
                closeQuietly(orderInsertSub);
            }
        } finally {
            driver.close();
        }
    }

    @Test
    void restartApplyWaitsForDistributedBatchToBecomeReadableFromWalFile() throws Exception {
        Path aeronDir = tempDir.resolve("aeron");
        Files.createDirectories(aeronDir);
        MediaDriver driver = MediaDriver.launch(new MediaDriver.Context()
                .aeronDirectoryName(aeronDir.toAbsolutePath().toString())
                .dirDeleteOnStart(true)
                .dirDeleteOnShutdown(true)
                .warnIfDirectoryExists(false));
        SlotStreamTopology topology = SlotStreamTopology.defaults();
        int orderSlot = SlotRouter.orderSlot(2, topology.orderSlotCount());
        Path walRoot = tempDir.resolve("wal");
        try (Aeron aeron = AeronSupport.connect(aeronDir)) {
            Subscription orderInsertSub =
                    aeron.addSubscription(CHANNEL, topology.orderInsertStream(orderSlot));
            // force 间隔放长到 60s：writer 已 append 但缓冲未 flush，只有重启申请的 commit
            // 才能让已分发批次变得可读，从而验证申请确实等待/落实了 WAL 持久化。
            WalService service = WalService.start(
                    aeron, CHANNEL, topology, walRoot, 1_000, 60_000L);
            Publication submitWal = null;
            try {
                submitWal = aeron.addPublication(CHANNEL, topology.orderSubmitWalStream());
                offer(submitWal, OrderIngressCodec.encodeNewOrder(
                        21L,
                        new OrderRequest(
                                21L, 101L, 2, Side.BUY.code(), (byte) 0,
                                100L, 1L, "restart-persist", 1L)));
                await(() -> service.distributedSequence(
                        WalConsumedModel.ORDER_SLOT, orderSlot) == 1L);

                MessageWalReader reader =
                        new MessageWalReader(walRoot, MessageWalKind.ORDER, orderSlot);
                assertThat(reader.readAll().lastSequence()).isZero();

                WalConsumedQueryResult snapshot = service.requestRestart(
                        WalConsumedModel.ORDER_SLOT, orderSlot);
                assertThat(snapshot.distributedSequence()).isEqualTo(1L);
                assertThat(reader.readAll().lastSequence()).isEqualTo(1L);
            } finally {
                closeQuietly(submitWal);
                service.close();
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
