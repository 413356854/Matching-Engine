package com.exchange.bootstrap;

import static org.assertj.core.api.Assertions.assertThat;

import com.exchange.bootstrap.service.AeronOrderServer;
import com.exchange.bootstrap.service.AeronSettings;
import com.exchange.bootstrap.service.OrderQueryServer;
import com.exchange.common.api.OrderQueryRequest;
import com.exchange.common.api.OrderQueryResult;
import com.exchange.common.api.OrderRequest;
import com.exchange.common.api.OrderSummary;
import com.exchange.common.history.HistorySink;
import com.exchange.common.market.OrderStatus;
import com.exchange.common.market.Side;
import com.exchange.common.routing.SlotRouter;
import com.exchange.common.rpc.OrderIngressCodec;
import com.exchange.common.rpc.OrderSlotBatchCodec;
import com.exchange.order.entrust.OrderService;
import com.exchange.transport.SlotStreamTopology;
import com.exchange.transport.aeron.AeronSupport;
import com.exchange.transport.aeron.OrderQueryClient;
import io.aeron.Aeron;
import io.aeron.Publication;
import io.aeron.Subscription;
import io.aeron.driver.MediaDriver;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.function.BooleanSupplier;
import org.agrona.concurrent.UnsafeBuffer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** 实时委托查询链路：Order 查询线程 + 跨 Slot 聚合 + Aeron 请求/应答。 */
class OrderQueryPipelineTest {

    @TempDir
    Path tempDir;

    @Test
    void queriesCurrentOrdersAcrossOrderSlots() throws Exception {
        Path aeronDir = tempDir.resolve("aeron");
        Files.createDirectories(aeronDir);
        MediaDriver driver = MediaDriver.launch(new MediaDriver.Context()
                .aeronDirectoryName(aeronDir.toAbsolutePath().toString())
                .dirDeleteOnStart(true)
                .dirDeleteOnShutdown(true)
                .warnIfDirectoryExists(false));
        AeronSettings settings = new AeronSettings(
                aeronDir, "aeron:ipc", SlotStreamTopology.defaults());
        Aeron aeron = AeronSupport.connect(aeronDir);
        Subscription freezeWal = null;
        AeronOrderServer orderServer = null;
        OrderQueryServer queryServer = null;
        OrderQueryClient client = null;
        try {
            freezeWal = aeron.addSubscription(
                    settings.channel(), settings.accountFreezeWalStream());
            Map<Integer, OrderService.EngineSpec> engines = Map.of(
                    1, new OrderService.EngineSpec(1_024, 1_024, 0, 1),
                    2, new OrderService.EngineSpec(1_024, 1_024, 0, 1));
            orderServer = AeronOrderServer.start(aeron, settings, engines, HistorySink.NOOP);
            AeronOrderServer startedServer = orderServer;
            queryServer = OrderQueryServer.start(
                    aeron, settings.channel(), 1_500, 1_501, orderServer);
            client = OrderQueryClient.open(
                    aeron, settings.channel(), 1_500, 1_501, 3_000L);

            // symbolId 1 -> slot 1，symbolId 2 -> slot 0；同一用户的两个委托分布在两个 Slot。
            insertOrder(aeron, settings, 1L, 10L, 1, Side.BUY, 100L, 5L);
            insertOrder(aeron, settings, 2L, 10L, 2, Side.SELL, 200L, 3L);
            await(() -> startedServer.newOrderCount(0) == 1L
                    && startedServer.newOrderCount(1) == 1L, 5_000L);

            OrderQueryResult byUser =
                    client.queryUser(new OrderQueryRequest(10L, 0, 0, 0, 20));
            assertThat(byUser.total()).isEqualTo(2);
            assertThat(byUser.orders()).extracting(OrderSummary::orderId)
                    .containsExactly(2L, 1L);
            assertThat(byUser.orders()).allSatisfy(order -> {
                assertThat(order.userId()).isEqualTo(10L);
                assertThat(order.status()).isEqualTo(OrderStatus.FREEZE_PENDING.code());
            });

            OrderQueryResult bySymbol =
                    client.queryAdmin(new OrderQueryRequest(0L, 2, 0, 0, 20));
            assertThat(bySymbol.total()).isEqualTo(1);
            assertThat(bySymbol.orders()).singleElement().satisfies(order -> {
                assertThat(order.orderId()).isEqualTo(2L);
                assertThat(order.symbolId()).isEqualTo(2);
                assertThat(order.side()).isEqualTo(Side.SELL.code());
                assertThat(order.price()).isEqualTo(200L);
                assertThat(order.quantity()).isEqualTo(3L);
                assertThat(order.remainingQuantity()).isEqualTo(3L);
            });

            OrderQueryResult otherUser =
                    client.queryUser(new OrderQueryRequest(99L, 0, 0, 0, 20));
            assertThat(otherUser.total()).isZero();
            assertThat(otherUser.orders()).isEmpty();
        } finally {
            if (client != null) {
                client.close();
            }
            if (queryServer != null) {
                queryServer.close();
            }
            if (orderServer != null) {
                orderServer.close();
            }
            if (freezeWal != null) {
                freezeWal.close();
            }
            aeron.close();
            driver.close();
        }
    }

    private static void insertOrder(
            Aeron aeron,
            AeronSettings settings,
            long orderId,
            long userId,
            int symbolId,
            Side side,
            long price,
            long quantity) {
        int slot = SlotRouter.orderSlot(symbolId, settings.orderSlotCount());
        byte[] newOrder = OrderIngressCodec.encodeNewOrder(
                orderId,
                new OrderRequest(
                        orderId, userId, symbolId, side.code(), (byte) 0,
                        price, quantity, "q-" + orderId, 1L));
        byte[] batch = OrderSlotBatchCodec.encode(
                slot,
                OrderSlotBatchCodec.Lane.INSERT,
                orderId,
                List.of(new OrderSlotBatchCodec.Record(newOrder)));
        try (Publication publication = aeron.addPublication(
                settings.channel(), settings.orderInsertStream(slot))) {
            UnsafeBuffer buffer = new UnsafeBuffer(batch);
            long deadline = System.nanoTime() + 5_000_000_000L;
            while (true) {
                long result = publication.offer(buffer, 0, batch.length);
                if (result >= 0L) {
                    return;
                }
                if (result == Publication.CLOSED || System.nanoTime() > deadline) {
                    throw new IllegalStateException("failed to offer insert batch: " + result);
                }
                Thread.onSpinWait();
            }
        }
    }

    private static void await(BooleanSupplier condition, long timeoutMillis)
            throws InterruptedException {
        long deadline = System.nanoTime() + timeoutMillis * 1_000_000L;
        while (!condition.getAsBoolean()) {
            if (System.nanoTime() > deadline) {
                throw new AssertionError("condition not met within " + timeoutMillis + "ms");
            }
            Thread.sleep(10L);
        }
    }
}
