package com.exchange.bootstrap;

import static org.assertj.core.api.Assertions.assertThat;

import com.exchange.bootstrap.service.AeronOrderServer;
import com.exchange.bootstrap.service.AeronSettings;
import com.exchange.common.api.OrderRequest;
import com.exchange.common.history.HistorySink;
import com.exchange.common.market.OrderStatus;
import com.exchange.common.market.RejectReason;
import com.exchange.common.market.Side;
import com.exchange.common.notify.OrderNotificationRecord;
import com.exchange.common.rpc.FreezeBatchRecordCodec;
import com.exchange.common.rpc.OrderIngressCodec;
import com.exchange.common.rpc.OrderSlotBatchCodec;
import com.exchange.common.time.HighResClock;
import com.exchange.order.entrust.AsyncAccountPort;
import com.exchange.order.entrust.OrderService;
import com.exchange.transport.SlotStreamTopology;
import com.exchange.transport.aeron.AeronSupport;
import com.exchange.websocket.service.OrderNotificationConsumer;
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
import org.agrona.concurrent.UnsafeBuffer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * Order update 线程的委托通知结果集：freezeAck 收集下单成功/失败，撮合后覆盖为成交状态，
 * 按批次 best-effort 发到 {@code order-notify-aeron}（默认 Stream 1950），由
 * {@link OrderNotificationConsumer} 解码；无订阅者/背压时直接丢弃不阻塞 Order 主线程。
 */
class OrderNotificationTransportTest {

    private static final String CHANNEL = "aeron:ipc";
    private static final int SYMBOL = 1;
    private static final int SLOT = 1;

    @TempDir
    Path tempDir;

    @Test
    void publishesFreezeAckAndMatchingNotificationsAndConsumerReceivesThem() throws Exception {
        Path aeronDir = tempDir.resolve("aeron");
        Files.createDirectories(aeronDir);
        MediaDriver driver = MediaDriver.launch(new MediaDriver.Context()
                .aeronDirectoryName(aeronDir.toAbsolutePath().toString())
                .dirDeleteOnStart(true)
                .dirDeleteOnShutdown(true)
                .warnIfDirectoryExists(false));
        SlotStreamTopology topology = SlotStreamTopology.defaults();
        AeronSettings settings = new AeronSettings(aeronDir, CHANNEL, topology);
        List<OrderNotificationRecord> received = new CopyOnWriteArrayList<>();
        AtomicLong freezeBatches = new AtomicLong();
        AtomicLong resultBatches = new AtomicLong();
        AeronOrderServer server = null;
        OrderNotificationConsumer consumer = null;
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
            // 非通知队列的出站队列仍是阻塞 offer，测试必须订阅排空。
            marketDataSubscription = aeron.addSubscription(
                    CHANNEL, settings.marketDataStream());
            FragmentAssembler freezeAssembler = new FragmentAssembler(
                    (buffer, offset, length, header) -> {
                        byte[] payload = new byte[length];
                        buffer.getBytes(offset, payload);
                        if (FreezeBatchRecordCodec.isRecord(payload)) {
                            freezeBatches.incrementAndGet();
                        }
                    });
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
                settleSub.poll(ignore, 256);
                resultSub.poll(resultAssembler, 64);
                orderHistorySub.poll(ignore, 64);
                tradeHistorySub.poll(ignore, 64);
                marketDataSub.poll(ignore, 64);
            };

            consumer = new OrderNotificationConsumer(
                    aeron, CHANNEL, settings.orderNotifyStream(),
                    (slot, position, record) -> received.add(record));
            consumer.start();

            server = AeronOrderServer.start(
                    aeron, settings,
                    Map.of(SYMBOL, new OrderService.EngineSpec(4_096, 4_096, 0, 1)),
                    HistorySink.NOOP);
            assertThat(server.orderNotifyStreamId()).isEqualTo(settings.orderNotifyStream());
            assertThat(server.orderNotifyStreamId()).isEqualTo(1_950);

            insertInbound = aeron.addPublication(CHANNEL, settings.orderInsertStream(SLOT));
            updateInbound = aeron.addPublication(CHANNEL, settings.orderUpdateStream(SLOT));
            Publication insertInput = insertInbound;
            Publication updateInput = updateInbound;
            AtomicLong nextSequence = new AtomicLong(1L);
            java.util.function.Consumer<List<byte[]>> sendInsert = payloads ->
                    sendBatch(insertInput, OrderSlotBatchCodec.Lane.INSERT, nextSequence, payloads);
            java.util.function.Consumer<List<byte[]>> sendUpdate = payloads ->
                    sendBatch(updateInput, OrderSlotBatchCodec.Lane.UPDATE, nextSequence, payloads);

            // ① freezeAck 成功：收集 NEW 下单成功通知。
            sendInsert.accept(List.of(newOrder(101L, 50_001L, Side.SELL, 100L, 5L)));
            awaitCounter(freezeBatches, 1L, pollAll, "sell frozen");
            long resultsBefore = resultBatches.get();
            sendUpdate.accept(List.of(freezeAck(101L, 50_001L, AsyncAccountPort.OK)));
            TestAwait.until(() -> {
                pollAll.run();
                return resultBatches.get() > resultsBefore && findLatest(received, 101L) != null;
            }, 5_000L, "accepted notification for 101");
            OrderNotificationRecord accepted = findLatest(received, 101L);
            assertThat(accepted.userId()).isEqualTo(50_001L);
            assertThat(accepted.symbolId()).isEqualTo(SYMBOL);
            assertThat(accepted.status()).isEqualTo(OrderStatus.NEW.code());
            assertThat(accepted.rejectReason()).isEqualTo(RejectReason.NONE.code());
            assertThat(accepted.quantity()).isEqualTo(5L);
            assertThat(accepted.filledQuantity()).isZero();
            assertThat(accepted.filledAmount()).isZero();
            assertThat(accepted.submittedAtMicros()).isPositive();
            assertThat(accepted.submittedAtNanos()).isPositive();
            assertThat(accepted.updatedAtMicros())
                    .isGreaterThanOrEqualTo(accepted.submittedAtMicros());
            assertThat(accepted.updatedAtMicros())
                    .isGreaterThan(HighResClock.epochMicros() - 5_000_000L);

            // ② freezeAck 失败：收集 REJECTED + 失败原因。
            sendInsert.accept(List.of(newOrder(102L, 50_002L, Side.SELL, 100L, 2L)));
            awaitCounterAbove(freezeBatches, 1L, pollAll, "second sell frozen");
            long rejectedResultsBefore = resultBatches.get();
            sendUpdate.accept(List.of(freezeAck(
                    102L, 50_002L, AsyncAccountPort.INSUFFICIENT_FUNDS)));
            TestAwait.until(() -> {
                pollAll.run();
                return resultBatches.get() > rejectedResultsBefore
                        && findLatest(received, 102L) != null;
            }, 5_000L, "rejected notification for 102");
            OrderNotificationRecord rejected = findLatest(received, 102L);
            assertThat(rejected.status()).isEqualTo(OrderStatus.REJECTED.code());
            assertThat(rejected.rejectReason())
                    .isEqualTo(RejectReason.INSUFFICIENT_FUNDS.code());
            assertThat(rejected.quantity()).isEqualTo(2L);
            assertThat(rejected.filledQuantity()).isZero();

            // ③ 撮合：同一 update 批次里 freezeAck 下单成功通知被覆盖为成交状态；
            //    taker 与 maker 各产生一条最终状态通知。
            sendInsert.accept(List.of(newOrder(201L, 60_001L, Side.BUY, 100L, 4L)));
            awaitCounterAbove(freezeBatches, 2L, pollAll, "buy frozen");
            long matchResultsBefore = resultBatches.get();
            int receivedBeforeMatch = received.size();
            sendUpdate.accept(List.of(freezeAck(201L, 60_001L, AsyncAccountPort.OK)));
            TestAwait.until(() -> {
                pollAll.run();
                return resultBatches.get() > matchResultsBefore
                        && received.size() >= receivedBeforeMatch + 2
                        && received.stream()
                                .filter(r -> r.orderId() == 201L)
                                .findAny().isPresent();
            }, 5_000L, "matching notifications for 201");
            List<OrderNotificationRecord> matchBatch = new ArrayList<>(received);
            matchBatch = matchBatch.subList(receivedBeforeMatch, matchBatch.size());
            // 买方冻结成功通知被撮合状态覆盖，只在结果集中保留一条 FILLED。
            List<OrderNotificationRecord> buyNotifications = matchBatch.stream()
                    .filter(r -> r.orderId() == 201L).toList();
            assertThat(buyNotifications).hasSize(1);
            OrderNotificationRecord taker = buyNotifications.get(0);
            assertThat(taker.status()).isEqualTo(OrderStatus.FILLED.code());
            assertThat(taker.quantity()).isEqualTo(4L);
            assertThat(taker.filledQuantity()).isEqualTo(4L);
            assertThat(taker.filledAmount()).isEqualTo(400L);
            // 挂单方 101 被本轮撮合更新，收到 PARTIALLY_FILLED 通知。
            List<OrderNotificationRecord> makerNotifications = matchBatch.stream()
                    .filter(r -> r.orderId() == 101L).toList();
            assertThat(makerNotifications).hasSize(1);
            OrderNotificationRecord maker = makerNotifications.get(0);
            assertThat(maker.userId()).isEqualTo(50_001L);
            assertThat(maker.status()).isEqualTo(OrderStatus.PARTIALLY_FILLED.code());
            assertThat(maker.quantity()).isEqualTo(5L);
            assertThat(maker.filledQuantity()).isEqualTo(4L);
            assertThat(maker.filledAmount()).isEqualTo(400L);
            assertThat(consumer.notificationsReceived()).isGreaterThanOrEqualTo(4L);
            assertThat(consumer.decodeErrors()).isZero();
            assertThat(consumer.statusJson())
                    .contains("\"stream\":1950", "\"decodeErrors\":0");
            assertThat(server.orderNotifySentCount(SLOT)).isGreaterThanOrEqualTo(4L);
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

    @Test
    void dropsNotificationsWithoutBlockingWhenNoSubscriber() throws Exception {
        Path aeronDir = tempDir.resolve("aeron");
        Files.createDirectories(aeronDir);
        MediaDriver driver = MediaDriver.launch(new MediaDriver.Context()
                .aeronDirectoryName(aeronDir.toAbsolutePath().toString())
                .dirDeleteOnStart(true)
                .dirDeleteOnShutdown(true)
                .warnIfDirectoryExists(false));
        SlotStreamTopology topology = SlotStreamTopology.defaults();
        AeronSettings settings = new AeronSettings(aeronDir, CHANNEL, topology);
        AtomicLong freezeBatches = new AtomicLong();
        AtomicLong resultBatches = new AtomicLong();
        AeronOrderServer server = null;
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
            marketDataSubscription = aeron.addSubscription(
                    CHANNEL, settings.marketDataStream());
            FragmentAssembler freezeAssembler = new FragmentAssembler(
                    (buffer, offset, length, header) -> {
                        byte[] payload = new byte[length];
                        buffer.getBytes(offset, payload);
                        if (FreezeBatchRecordCodec.isRecord(payload)) {
                            freezeBatches.incrementAndGet();
                        }
                    });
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
                settleSub.poll(ignore, 256);
                resultSub.poll(resultAssembler, 64);
                orderHistorySub.poll(ignore, 64);
                tradeHistorySub.poll(ignore, 64);
                marketDataSub.poll(ignore, 64);
            };

            // 不启动 OrderNotificationConsumer：通知队列没有订阅者。
            server = AeronOrderServer.start(
                    aeron, settings,
                    Map.of(SYMBOL, new OrderService.EngineSpec(4_096, 4_096, 0, 1)),
                    HistorySink.NOOP);
            final AeronOrderServer startedServer = server;
            insertInbound = aeron.addPublication(CHANNEL, settings.orderInsertStream(SLOT));
            updateInbound = aeron.addPublication(CHANNEL, settings.orderUpdateStream(SLOT));
            Publication insertInput = insertInbound;
            Publication updateInput = updateInbound;
            AtomicLong nextSequence = new AtomicLong(1L);

            sendBatch(insertInput, OrderSlotBatchCodec.Lane.INSERT, nextSequence,
                    List.of(newOrder(301L, 70_001L, Side.SELL, 100L, 10L)));
            awaitCounter(freezeBatches, 1L, pollAll, "sell frozen without notification subscriber");
            long resultsBefore = resultBatches.get();
            sendBatch(updateInput, OrderSlotBatchCodec.Lane.UPDATE, nextSequence,
                    List.of(freezeAck(301L, 70_001L, AsyncAccountPort.OK)));
            // 通知队列无订阅者时 offer 立即返回 NOT_CONNECTED 并丢弃，update 线程不被阻塞。
            TestAwait.until(() -> {
                pollAll.run();
                return resultBatches.get() > resultsBefore
                        && startedServer.orderNotifyDroppedCount(SLOT) > 0L;
            }, 5_000L, "order processed and notification dropped");
            assertThat(startedServer.orderNotifySentCount(SLOT)).isZero();
            assertThat(startedServer.droppedMessageCount(SLOT)).isZero();
        } finally {
            closeQuietly(insertInbound);
            closeQuietly(updateInbound);
            if (server != null) {
                server.close();
            }
            closeQuietly(resultSubscription);
            closeQuietly(orderHistorySubscription);
            closeQuietly(tradeHistorySubscription);
            closeQuietly(marketDataSubscription);
            closeQuietly(settleSubscription);
            closeQuietly(freezeSubscription);
            driver.close();
        }
    }

    private static OrderNotificationRecord findLatest(
            List<OrderNotificationRecord> records, long orderId) {
        for (int i = records.size() - 1; i >= 0; i--) {
            if (records.get(i).orderId() == orderId) {
                return records.get(i);
            }
        }
        return null;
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
        offer(publication, OrderSlotBatchCodec.encodePayloads(
                SLOT, lane, nextSequence.getAndIncrement(), payloads));
    }

    private static byte[] newOrder(
            long orderId, long userId, Side side, long price, long quantity) {
        long submittedNanos = HighResClock.monotonicNanos() - 500_000L;
        OrderRequest request = new OrderRequest(
                orderId, userId, SYMBOL, side.code(), (byte) 0,
                price, quantity, "c-" + orderId,
                HighResClock.tagMonotonicNanos(submittedNanos));
        return OrderIngressCodec.encodeNewOrder(1_000_000L + orderId, request);
    }

    private static byte[] freezeAck(long orderId, long userId, byte result) {
        return OrderIngressCodec.encodeFreezeAck(
                orderId, orderId, userId, SYMBOL, result, SLOT);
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
