package com.exchange.bootstrap;

import static org.assertj.core.api.Assertions.assertThat;

import com.exchange.account.partition.AccountPartitions;
import com.exchange.bootstrap.config.MarketRegistry;
import com.exchange.bootstrap.service.AeronAccountServer;
import com.exchange.bootstrap.service.AeronOrderServer;
import com.exchange.bootstrap.service.AeronSettings;
import com.exchange.common.api.OrderRequest;
import com.exchange.common.history.HistorySink;
import com.exchange.common.market.Side;
import com.exchange.common.rpc.AccountCommandBatchCodec;
import com.exchange.common.rpc.AccountCommandCodec;
import com.exchange.common.rpc.FreezeAckBatchRecordCodec;
import com.exchange.common.rpc.FreezeBatchRecordCodec;
import com.exchange.common.rpc.OrderIngressCodec;
import com.exchange.common.rpc.OrderSlotBatchCodec;
import com.exchange.common.rpc.SlotWalEnvelope;
import com.exchange.order.entrust.OrderService;
import com.exchange.transport.SlotStreamTopology;
import com.exchange.transport.aeron.AeronSupport;
import io.aeron.Aeron;
import io.aeron.Publication;
import io.aeron.Subscription;
import io.aeron.driver.MediaDriver;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.LockSupport;
import org.agrona.concurrent.UnsafeBuffer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * 下游 WAL 无订阅者时，Order/Account Worker 必须阻塞等待，不能超时丢弃已经处理的消息。
 */
class WorkerOfferBackpressureTest {

    private static final String CHANNEL = "aeron:ipc";

    @TempDir
    Path tempDir;

    @Test
    void orderWorkerBlocksUntilAccountWalAcceptsFreezeCommand() throws Exception {
        Path aeronDir = tempDir.resolve("aeron");
        Files.createDirectories(aeronDir);
        MediaDriver driver = MediaDriver.launch(new MediaDriver.Context()
                .aeronDirectoryName(aeronDir.toAbsolutePath().toString())
                .dirDeleteOnStart(true)
                .dirDeleteOnShutdown(true)
                .warnIfDirectoryExists(false));
        try (Aeron aeron = AeronSupport.connect(aeronDir)) {
            SlotStreamTopology topology = SlotStreamTopology.defaults();
            AeronSettings settings = new AeronSettings(aeronDir, CHANNEL, topology);
        AeronOrderServer orderServer = AeronOrderServer.start(
                aeron, settings,
                Map.of(1, new OrderService.EngineSpec(1_024, 1_024, 0, 1)),
                HistorySink.NOOP);
            Publication orderSlotInput = null;
            Subscription accountFreezeWalSubscription = null;
            try {
                orderSlotInput = aeron.addPublication(
                        settings.channel(), topology.orderInsertStream(1));
                byte[] newOrder = OrderIngressCodec.encodeNewOrder(
                        10L,
                        new OrderRequest(
                                1L, 101L, 1, Side.BUY.code(), (byte) 0,
                                100L, 1L, "backpressure-buy", 1L));
                offer(orderSlotInput, OrderSlotBatchCodec.encode(
                        1, OrderSlotBatchCodec.Lane.INSERT, 1L,
                        List.of(new OrderSlotBatchCodec.Record(newOrder))), 5_000L);
                TestAwait.until(
                        () -> orderServer.newOrderCount(1) == 1L, 2_000L,
                        "order worker receives new order");

                // 超过旧的 2s offer 超时；新实现必须仍保留冻结命令，dropped 必须保持 0。
                TestAwait.sleep(2_300L);
                assertThat(orderServer.droppedMessageCount(1)).isZero();

                accountFreezeWalSubscription = aeron.addSubscription(
                        settings.channel(), topology.accountFreezeWalStream());
                AccountCommandCodec.Freeze freeze =
                        awaitFreeze(accountFreezeWalSubscription, 5_000L);
                assertThat(freeze.orderId()).isEqualTo(1L);
                assertThat(freeze.userId()).isEqualTo(101L);
                assertThat(freeze.accountId()).isEqualTo(1);
                assertThat(freeze.amount()).isEqualTo(100L);
                assertThat(orderServer.droppedMessageCount(1)).isZero();
            } finally {
                closeQuietly(accountFreezeWalSubscription);
                closeQuietly(orderSlotInput);
                orderServer.close();
            }
        } finally {
            driver.close();
        }
    }

    @Test
    void accountWorkerBlocksUntilOrderWalAcceptsFreezeAck() throws Exception {
        Path aeronDir = tempDir.resolve("aeron");
        Files.createDirectories(aeronDir);
        MediaDriver driver = MediaDriver.launch(new MediaDriver.Context()
                .aeronDirectoryName(aeronDir.toAbsolutePath().toString())
                .dirDeleteOnStart(true)
                .dirDeleteOnShutdown(true)
                .warnIfDirectoryExists(false));
        try (Aeron aeron = AeronSupport.connect(aeronDir)) {
            SlotStreamTopology topology = SlotStreamTopology.defaults();
            AeronSettings settings = new AeronSettings(aeronDir, CHANNEL, topology);
            MarketRegistry market = MarketRegistry.of(
                    MarketRegistry.DEFAULT_ACCOUNTS, MarketRegistry.DEFAULT_SYMBOLS);
            AccountPartitions accounts = new AccountPartitions(
                    settings.accountSlotCount(), market.accountCount());
            long userId = 1L;
            accounts.deposit(userId, market.accountId("USDT"), 1_000L);
            AeronAccountServer accountServer = AeronAccountServer.start(
                    aeron, settings, accounts, market);
            Publication accountSlotInput = null;
            Subscription orderFreezeAckWalSubscription = null;
            try {
                accountSlotInput = aeron.addPublication(
                        settings.channel(), topology.accountRequestStream(1));
                byte[] freeze = AccountCommandCodec.encodeFreeze(
                        userId, 77L, 77L, 1, 1, 100L);
                offer(accountSlotInput, SlotWalEnvelope.encode(1L, 1, freeze), 5_000L);
                TestAwait.until(
                        () -> accountServer.freezeCount(1) == 1L, 2_000L,
                        "account worker receives freeze command");

                // 超过旧的 2s offer 超时；回执必须仍保留，dropped 必须保持 0。
                TestAwait.sleep(2_300L);
                assertThat(accountServer.droppedCount(1)).isZero();

                orderFreezeAckWalSubscription = aeron.addSubscription(
                        settings.channel(), topology.orderFreezeAckWalStream());
                OrderIngressCodec.FreezeAck ack =
                        awaitFreezeAck(orderFreezeAckWalSubscription, 5_000L);
                assertThat(ack.orderId()).isEqualTo(77L);
                assertThat(ack.userId()).isEqualTo(userId);
                assertThat(ack.symbolId()).isEqualTo(1);
                assertThat(accountServer.droppedCount(1)).isZero();
            } finally {
                closeQuietly(orderFreezeAckWalSubscription);
                closeQuietly(accountSlotInput);
                accountServer.close();
            }
        } finally {
            driver.close();
        }
    }

    private static void offer(Publication publication, byte[] payload, long timeoutMillis) {
        UnsafeBuffer buffer = new UnsafeBuffer(payload);
        long deadline = System.nanoTime() + timeoutMillis * 1_000_000L;
        while (true) {
            long result = publication.offer(buffer, 0, payload.length);
            if (result >= 0L) {
                return;
            }
            if (result == Publication.CLOSED) {
                throw new IllegalStateException("test publication closed");
            }
            if (System.nanoTime() > deadline) {
                throw new AssertionError("test publication offer timed out: " + result);
            }
            LockSupport.parkNanos(100_000L);
        }
    }

    private static AccountCommandCodec.Freeze awaitFreeze(
            Subscription subscription, long timeoutMillis) {
        AtomicReference<AccountCommandCodec.Freeze> holder = new AtomicReference<>();
        long deadline = System.nanoTime() + timeoutMillis * 1_000_000L;
        while (holder.get() == null) {
            subscription.poll((buffer, offset, length, header) -> {
                byte[] payload = new byte[length];
                buffer.getBytes(offset, payload);
                if (FreezeBatchRecordCodec.isRecord(payload)) {
                    return;
                }
                List<byte[]> commands = AccountCommandBatchCodec.isBatch(payload)
                        ? AccountCommandBatchCodec.decode(payload)
                        : List.of(payload);
                for (byte[] commandPayload : commands) {
                    AccountCommandCodec.Command command =
                            AccountCommandCodec.decode(commandPayload);
                    if (command instanceof AccountCommandCodec.Freeze freeze) {
                        holder.set(freeze);
                    }
                }
            }, 16);
            if (holder.get() == null) {
                if (System.nanoTime() > deadline) {
                    throw new AssertionError("freeze command was not delivered");
                }
                LockSupport.parkNanos(200_000L);
            }
        }
        return holder.get();
    }

    private static OrderIngressCodec.FreezeAck awaitFreezeAck(
            Subscription subscription, long timeoutMillis) {
        AtomicReference<OrderIngressCodec.FreezeAck> holder = new AtomicReference<>();
        long deadline = System.nanoTime() + timeoutMillis * 1_000_000L;
        while (holder.get() == null) {
            subscription.poll((buffer, offset, length, header) -> {
                byte[] payload = new byte[length];
                buffer.getBytes(offset, payload);
                if (FreezeAckBatchRecordCodec.isRecord(payload)) {
                    return;
                }
                OrderIngressCodec.Message message = OrderIngressCodec.decode(payload);
                if (message instanceof OrderIngressCodec.FreezeAck ack) {
                    holder.set(ack);
                }
            }, 16);
            if (holder.get() == null) {
                if (System.nanoTime() > deadline) {
                    throw new AssertionError("freeze ack was not delivered");
                }
                LockSupport.parkNanos(200_000L);
            }
        }
        return holder.get();
    }

    private static void closeQuietly(AutoCloseable closeable) {
        if (closeable == null) {
            return;
        }
        try {
            closeable.close();
        } catch (Exception ignored) {
            // test cleanup
        }
    }
}
