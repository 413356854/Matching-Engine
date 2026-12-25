package com.exchange.bootstrap;

import static org.assertj.core.api.Assertions.assertThat;

import com.exchange.bootstrap.service.AeronOrderServer;
import com.exchange.bootstrap.service.AeronSettings;
import com.exchange.common.api.OrderRequest;
import com.exchange.common.history.HistorySink;
import com.exchange.common.market.OrderBookSnapshot;
import com.exchange.common.market.Side;
import com.exchange.common.rpc.OrderIngressCodec;
import com.exchange.common.rpc.OrderSlotBatchCodec;
import com.exchange.order.entrust.AsyncAccountPort;
import com.exchange.order.entrust.OrderService;
import com.exchange.transport.SlotStreamTopology;
import com.exchange.transport.aeron.AeronSupport;
import com.exchange.websocket.service.OrderBookSnapshotCache;
import com.exchange.websocket.service.OrderBookSnapshotConsumer;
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
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.LockSupport;
import org.agrona.DirectBuffer;
import org.agrona.concurrent.UnsafeBuffer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * Order update 线程批次撮合结束后的盘口快照发布与 websocket 模块消费：
 * 档位聚合数量随入档 / 撮合减量变化，按 {@code orderbook.depth} 截断后发送到独立的
 * {@code orderbook-aeron} 队列，由 {@link OrderBookSnapshotConsumer} 解码写入缓存。
 */
class OrderBookSnapshotTransportTest {

    private static final String CHANNEL = "aeron:ipc";
    private static final int SYMBOL = 1;
    private static final int SLOT = 1;
    private static final int PUBLISH_DEPTH = 2;

    @TempDir
    Path tempDir;

    @Test
    void publishesTopDepthAfterUpdateBatchAndConsumerCachesSnapshots() throws Exception {
        Path aeronDir = tempDir.resolve("aeron");
        Files.createDirectories(aeronDir);
        MediaDriver driver = MediaDriver.launch(new MediaDriver.Context()
                .aeronDirectoryName(aeronDir.toAbsolutePath().toString())
                .dirDeleteOnStart(true)
                .dirDeleteOnShutdown(true)
                .warnIfDirectoryExists(false));
        SlotStreamTopology topology = SlotStreamTopology.defaults();
        AeronSettings settings = new AeronSettings(aeronDir, CHANNEL, topology);
        OrderBookSnapshotCache cache = new OrderBookSnapshotCache();
        List<OrderBookSnapshot> received = new CopyOnWriteArrayList<>();
        AtomicLong freezeBatches = new AtomicLong();
        AtomicLong resultBatches = new AtomicLong();
        AtomicLong settleRecords = new AtomicLong();
        AeronOrderServer server = null;
        OrderBookSnapshotConsumer consumer = null;
        Subscription freezeSubscription = null;
        Subscription settleSubscription = null;
        Subscription resultSubscription = null;
        Subscription orderHistorySubscription = null;
        Subscription tradeHistorySubscription = null;
        Subscription marketDataSubscription = null;
        Publication insertInbound = null;
        Publication updateInbound = null;
        try (Aeron aeron = AeronSupport.connect(aeronDir)) {
            freezeSubscription = aeron.addSubscription(
                    CHANNEL, settings.accountFreezeWalStream());
            settleSubscription = aeron.addSubscription(
                    CHANNEL, settings.accountSettleWalStream());
            resultSubscription = aeron.addSubscription(
                    CHANNEL, settings.orderReplyStream(SLOT));
            orderHistorySubscription = aeron.addSubscription(
                    CHANNEL, settings.orderHistoryStream(SLOT));
            tradeHistorySubscription = aeron.addSubscription(
                    CHANNEL, settings.orderTradeStream(SLOT));
            // Order update 线程有成交时还会向共享行情队列发 MarketDataTick，
            // 单测必须订阅排空，否则无订阅者时 Aeron offer 返回 NOT_CONNECTED 阻塞 update 线程。
            marketDataSubscription = aeron.addSubscription(
                    CHANNEL, settings.marketDataStream());
            FragmentAssembler freezeAssembler = new FragmentAssembler(
                    (buffer, offset, length, header) -> freezeBatches.incrementAndGet());
            FragmentAssembler settleAssembler = new FragmentAssembler(
                    (buffer, offset, length, header) -> settleRecords.incrementAndGet());
            FragmentAssembler resultAssembler = new FragmentAssembler(
                    (buffer, offset, length, header) -> resultBatches.incrementAndGet());
            FragmentAssembler ignore = new FragmentAssembler(
                    (buffer, offset, length, header) -> { });
            Subscription freezeSub = freezeSubscription;
            Subscription settleSub = settleSubscription;
            Subscription resultSub = resultSubscription;
            Subscription orderHistorySub = orderHistorySubscription;
            Subscription tradeHistorySub = tradeHistorySubscription;
            Subscription marketDataSub = marketDataSubscription;
            Runnable pollAll = () -> {
                freezeSub.poll(freezeAssembler, 256);
                settleSub.poll(settleAssembler, 256);
                resultSub.poll(resultAssembler, 64);
                orderHistorySub.poll(ignore, 64);
                tradeHistorySub.poll(ignore, 64);
                marketDataSub.poll(ignore, 64);
            };

            consumer = new OrderBookSnapshotConsumer(
                    aeron, CHANNEL, settings.orderBookStream(),
                    (slot, position, snapshot) -> {
                        received.add(snapshot);
                        cache.update(snapshot);
                    });
            consumer.start();

            server = AeronOrderServer.start(
                    aeron, settings,
                    Map.of(SYMBOL, new OrderService.EngineSpec(4_096, 4_096, 0, 1)),
                    HistorySink.NOOP,
                    PUBLISH_DEPTH);
            assertThat(server.orderBookStreamId()).isEqualTo(settings.orderBookStream());
            assertThat(server.orderBookStreamId()).isEqualTo(1_800);

            insertInbound = aeron.addPublication(CHANNEL, settings.orderInsertStream(SLOT));
            updateInbound = aeron.addPublication(CHANNEL, settings.orderUpdateStream(SLOT));
            Publication insertInput = insertInbound;
            Publication updateInput = updateInbound;
            AtomicLong nextSequence = new AtomicLong(1L);
            java.util.function.Consumer<List<byte[]>> sendInsert = payloads ->
                    sendBatch(insertInput, OrderSlotBatchCodec.Lane.INSERT, nextSequence, payloads);
            java.util.function.Consumer<List<byte[]>> sendUpdate = payloads ->
                    sendBatch(updateInput, OrderSlotBatchCodec.Lane.UPDATE, nextSequence, payloads);

            // ① 三档卖单挂簿：同价两笔（100 价 2+3）、101 价 1 笔；发布深度 2 只保留前两档。
            sendInsert.accept(List.of(
                    newOrder(101L, 50_001L, Side.SELL, 100L, 2L),
                    newOrder(102L, 50_002L, Side.SELL, 100L, 3L),
                    newOrder(103L, 50_003L, Side.SELL, 101L, 1L)));
            awaitCounter(freezeBatches, 1L, pollAll, "three resting sells frozen");
            sendUpdate.accept(List.of(
                    freezeAck(101L, 50_001L),
                    freezeAck(102L, 50_002L),
                    freezeAck(103L, 50_003L)));
            TestAwait.until(() -> {
                pollAll.run();
                return received.size() >= 1 && resultBatches.get() >= 1L;
            }, 5_000L, "order book snapshot after resting sells");

            OrderBookSnapshot first = received.get(0);
            assertThat(first.symbolId()).isEqualTo(SYMBOL);
            assertThat(first.version()).isPositive();
            assertThat(first.bids()).isEmpty();
            assertThat(first.asks()).containsExactly(
                    new OrderBookSnapshot.Level(100L, 5L, 2),
                    new OrderBookSnapshot.Level(101L, 1L, 1));
            assertThat(cache.get(SYMBOL)).isEqualTo(first);
            assertThat(consumer.snapshotsReceived()).isEqualTo(1L);
            assertThat(consumer.decodeErrors()).isZero();
            assertThat(consumer.statusJson())
                    .contains("\"stream\":1800", "\"snapshots\":1", "\"lastSymbolId\":1");
            // 排空本批结果/结算记录，避免影响后续等待条件。
            pollAll.run();

            // ② 买方在同一 update 批次吃掉 100 价 4 个数量：挂单 101 全成、102 剩 1；
            //    卖盘 100 档聚合数量减为 1（订单数 1），并产生新的盘口快照。
            long freezeBeforeBuy = freezeBatches.get();
            sendInsert.accept(List.of(newOrder(201L, 60_001L, Side.BUY, 100L, 4L)));
            awaitCounterAbove(freezeBatches, freezeBeforeBuy, pollAll, "taker buy frozen");
            long resultsBeforeBuy = resultBatches.get();
            sendUpdate.accept(List.of(freezeAck(201L, 60_001L)));
            TestAwait.until(() -> {
                pollAll.run();
                return received.size() >= 2 && resultBatches.get() > resultsBeforeBuy;
            }, 5_000L, "order book snapshot after taker fill");

            OrderBookSnapshot second = received.get(1);
            assertThat(second.symbolId()).isEqualTo(SYMBOL);
            assertThat(second.version()).isGreaterThan(first.version());
            assertThat(second.bids()).isEmpty();
            assertThat(second.asks()).containsExactly(
                    new OrderBookSnapshot.Level(100L, 1L, 1),
                    new OrderBookSnapshot.Level(101L, 1L, 1));
            assertThat(cache.get(SYMBOL).version()).isEqualTo(second.version());
            assertThat(consumer.snapshotsReceived()).isEqualTo(2L);
            assertThat(server.droppedMessageCount(SLOT)).isZero();
        } finally {
            closeQuietly(insertInbound);
            closeQuietly(updateInbound);
            if (server != null) {
                server.close();
            }
            closeQuietly(consumer);
            closeQuietly(resultSubscription);
            closeQuietly(orderHistorySubscription);
            closeQuietly(tradeHistorySubscription);
            closeQuietly(marketDataSubscription);
            closeQuietly(settleSubscription);
            closeQuietly(freezeSubscription);
            driver.close();
        }
    }

    private static void awaitCounter(
            AtomicLong counter, long target, Runnable pollAll, String description) {
        TestAwait.until(() -> {
            pollAll.run();
            return counter.get() >= target;
        }, 5_000L, description);
    }

    private static void awaitCounterAbove(
            AtomicLong counter, long previous, Runnable pollAll, String description) {
        TestAwait.until(() -> {
            pollAll.run();
            return counter.get() > previous;
        }, 5_000L, description);
    }

    private static void sendBatch(
            Publication publication,
            OrderSlotBatchCodec.Lane lane,
            AtomicLong nextSequence,
            List<byte[]> payloads) {
        // 一个批次只取一个序列号。
        offer(publication, OrderSlotBatchCodec.encodePayloads(
                SLOT, lane, nextSequence.getAndIncrement(), payloads));
    }

    private static byte[] newOrder(
            long orderId, long userId, Side side, long price, long quantity) {
        OrderRequest request = new OrderRequest(
                orderId, userId, SYMBOL, side.code(), (byte) 0,
                price, quantity, "c-" + orderId, 1L);
        return OrderIngressCodec.encodeNewOrder(1_000_000L + orderId, request);
    }

    private static byte[] freezeAck(long orderId, long userId) {
        return OrderIngressCodec.encodeFreezeAck(
                orderId, orderId, userId, SYMBOL, AsyncAccountPort.OK, SLOT);
    }

    private static void offer(Publication publication, byte[] payload) {
        UnsafeBuffer buffer = new UnsafeBuffer(payload);
        long deadline = System.nanoTime() + 5_000_000_000L;
        while (true) {
            long result = publication.offer(buffer, 0, payload.length);
            if (result >= 0L) {
                return;
            }
            if (result == Publication.CLOSED) {
                throw new AssertionError("test publication closed");
            }
            if (System.nanoTime() > deadline) {
                throw new AssertionError("test publication offer timed out: " + result);
            }
            LockSupport.parkNanos(100_000L);
        }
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
