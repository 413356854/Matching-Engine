package com.exchange.bootstrap;

import static org.assertj.core.api.Assertions.assertThat;

import com.exchange.bootstrap.service.AeronOrderServer;
import com.exchange.bootstrap.service.AeronSettings;
import com.exchange.common.api.OrderRequest;
import com.exchange.common.history.HistorySink;
import com.exchange.common.history.TradeHistoryRecord;
import com.exchange.common.market.MarketDataTick;
import com.exchange.common.market.Side;
import com.exchange.common.rpc.MarketDataTickCodec;
import com.exchange.common.rpc.OrderIngressCodec;
import com.exchange.common.rpc.OrderSlotBatchCodec;
import com.exchange.common.rpc.TradeHistoryBatchCodec;
import com.exchange.marketdata.stream.MarketDataTickConsumer;
import com.exchange.order.entrust.AsyncAccountPort;
import com.exchange.order.entrust.OrderService;
import com.exchange.transport.SlotStreamTopology;
import com.exchange.transport.aeron.AeronSupport;
import io.aeron.Aeron;
import io.aeron.FragmentAssembler;
import io.aeron.Publication;
import io.aeron.Subscription;
import io.aeron.driver.MediaDriver;
import io.aeron.logbuffer.FragmentHandler;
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
 * Order update 线程 freezeAck 撮合后的行情聚合与传输：
 * 同一 update 批次内多笔成交聚合为一条行情（OHLC/总数量/总金额/笔数，时间取最后一条成交记录），
 * 发送到行情队列，由 marketdata 模块的 {@link MarketDataTickConsumer} 解码消费。
 */
class MarketDataTickTransportTest {

    private static final String CHANNEL = "aeron:ipc";
    private static final int SYMBOL = 1;
    private static final int SLOT = 1;

    @TempDir
    Path tempDir;

    @Test
    void aggregatesUpdateBatchTradesIntoTickAndConsumerReceivesIt() throws Exception {
        Path aeronDir = tempDir.resolve("aeron");
        Files.createDirectories(aeronDir);
        MediaDriver driver = MediaDriver.launch(new MediaDriver.Context()
                .aeronDirectoryName(aeronDir.toAbsolutePath().toString())
                .dirDeleteOnStart(true)
                .dirDeleteOnShutdown(true)
                .warnIfDirectoryExists(false));
        SlotStreamTopology topology = SlotStreamTopology.defaults();
        AeronSettings settings = new AeronSettings(aeronDir, CHANNEL, topology);
        List<TradeHistoryRecord> tradeRecords = new CopyOnWriteArrayList<>();
        List<MarketDataTickCodec.Decoded> ticks = new CopyOnWriteArrayList<>();
        AtomicLong freezeBatches = new AtomicLong();
        AtomicLong resultBatches = new AtomicLong();
        AeronOrderServer server = null;
        MarketDataTickConsumer consumer = null;
        Subscription freezeSubscription = null;
        Subscription settleSubscription = null;
        Subscription resultSubscription = null;
        Subscription orderHistorySubscription = null;
        Subscription tradeHistorySubscription = null;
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
            FragmentHandler ignore = (buffer, offset, length, header) -> { };
            FragmentAssembler freezeAssembler = new FragmentAssembler(
                    (buffer, offset, length, header) -> freezeBatches.incrementAndGet());
            FragmentAssembler resultAssembler = new FragmentAssembler(
                    (buffer, offset, length, header) -> resultBatches.incrementAndGet());
            FragmentAssembler tradeHistoryAssembler = new FragmentAssembler(
                    (buffer, offset, length, header) -> {
                        TradeHistoryBatchCodec.Batch batch = TradeHistoryBatchCodec.decode(
                                copyBytes(buffer, offset, length));
                        assertThat(batch.slot()).isEqualTo(SLOT);
                        tradeRecords.addAll(batch.records());
                    });
            Subscription freezeSub = freezeSubscription;
            Subscription settleSub = settleSubscription;
            Subscription resultSub = resultSubscription;
            Subscription orderHistorySub = orderHistorySubscription;
            Subscription tradeHistorySub = tradeHistorySubscription;
            Runnable pollAll = () -> {
                freezeSub.poll(freezeAssembler, 256);
                settleSub.poll(ignore, 256);
                resultSub.poll(resultAssembler, 64);
                orderHistorySub.poll(ignore, 64);
                tradeHistorySub.poll(tradeHistoryAssembler, 64);
            };

            consumer = new MarketDataTickConsumer(
                    aeron, CHANNEL, settings.marketDataStream(),
                    (slot, position, tick) ->
                            ticks.add(new MarketDataTickCodec.Decoded(slot, tick)));
            consumer.start();

            server = AeronOrderServer.start(
                    aeron, settings,
                    Map.of(SYMBOL, new OrderService.EngineSpec(4_096, 4_096, 0, 1)),
                    HistorySink.NOOP);
            assertThat(server.marketDataStreamId()).isEqualTo(settings.marketDataStream());
            insertInbound = aeron.addPublication(CHANNEL, settings.orderInsertStream(SLOT));
            updateInbound = aeron.addPublication(CHANNEL, settings.orderUpdateStream(SLOT));
            Publication insertInput = insertInbound;
            Publication updateInput = updateInbound;
            AtomicLong nextSequence = new AtomicLong(1L);
            java.util.function.Consumer<List<byte[]>> sendInsert = payloads ->
                    sendBatch(insertInput, OrderSlotBatchCodec.Lane.INSERT, nextSequence, payloads);
            java.util.function.Consumer<List<byte[]>> sendUpdate = payloads ->
                    sendBatch(updateInput, OrderSlotBatchCodec.Lane.UPDATE, nextSequence, payloads);

            // ① 三张不同价位的卖单挂簿：先 insert 冻结，再 update ACK 进入撮合挂单。
            sendInsert.accept(List.of(
                    newOrder(101L, 50_001L, Side.SELL, 100L, 2L),
                    newOrder(102L, 50_002L, Side.SELL, 102L, 3L),
                    newOrder(103L, 50_003L, Side.SELL, 101L, 1L)));
            awaitCounter(freezeBatches, 1L, pollAll, "three resting sells frozen");
            sendUpdate.accept(List.of(
                    freezeAck(101L, 50_001L),
                    freezeAck(102L, 50_002L),
                    freezeAck(103L, 50_003L)));
            TestAwait.until(() -> {
                pollAll.run();
                return resultBatches.get() >= 1L;
            }, 5_000L, "resting sells acknowledged");
            assertThat(tradeRecords).isEmpty();
            assertThat(ticks).isEmpty();

            // ② 买方 ACK 后在同一个 update 批次内连续吃掉三档卖单：产生 3 条成交记录，
            //    聚合为一条行情，时间取本批最后一条成交记录的时间。
            long freezeBeforeBuy = freezeBatches.get();
            sendInsert.accept(List.of(newOrder(201L, 60_001L, Side.BUY, 102L, 6L)));
            awaitCounterAbove(freezeBatches, freezeBeforeBuy, pollAll, "taker buy frozen");
            sendUpdate.accept(List.of(freezeAck(201L, 60_001L)));
            TestAwait.until(() -> {
                pollAll.run();
                return ticks.size() >= 1 && tradeRecords.size() >= 3;
            }, 5_000L, "aggregated tick from three trades in one update batch");

            assertThat(tradeRecords).extracting(TradeHistoryRecord::price)
                    .containsExactly(100L, 101L, 102L);
            assertThat(ticks).hasSize(1);
            MarketDataTickCodec.Decoded decoded = ticks.get(0);
            assertThat(decoded.slot()).isEqualTo(SLOT);
            MarketDataTick tick = decoded.tick();
            assertThat(tick.symbolId()).isEqualTo(SYMBOL);
            assertThat(tick.openPrice()).isEqualTo(100L);
            assertThat(tick.highPrice()).isEqualTo(102L);
            assertThat(tick.lowPrice()).isEqualTo(100L);
            assertThat(tick.closePrice()).isEqualTo(102L);
            assertThat(tick.totalQuantity()).isEqualTo(6L);
            assertThat(tick.totalAmount()).isEqualTo(607L);
            assertThat(tick.tradeCount()).isEqualTo(3);
            assertThat(tick.timestampMicros())
                    .isEqualTo(tradeRecords.get(tradeRecords.size() - 1).executedAtMicros());
            assertThat(consumer.ticksReceived()).isEqualTo(1L);
            assertThat(consumer.decodeErrors()).isZero();
            // 排空本批可能产生的 Release 冻结命令批次，保证后续冻结计数基线稳定。
            pollAll.run();

            // ③ 下一个 update 批次只产生 1 笔成交：生成新的一条行情（单笔 OHLC 相同）。
            long freezeBeforeSecondSell = freezeBatches.get();
            sendInsert.accept(List.of(newOrder(301L, 50_004L, Side.SELL, 105L, 1L)));
            awaitCounterAbove(
                    freezeBatches, freezeBeforeSecondSell, pollAll, "second resting sell frozen");
            long resultsBeforeSellAck = resultBatches.get();
            sendUpdate.accept(List.of(freezeAck(301L, 50_004L)));
            TestAwait.until(() -> {
                pollAll.run();
                return resultBatches.get() > resultsBeforeSellAck;
            }, 5_000L, "second resting sell acknowledged");

            long freezeBeforeSecondBuy = freezeBatches.get();
            sendInsert.accept(List.of(newOrder(401L, 60_002L, Side.BUY, 105L, 1L)));
            awaitCounterAbove(
                    freezeBatches, freezeBeforeSecondBuy, pollAll, "second taker buy frozen");
            sendUpdate.accept(List.of(freezeAck(401L, 60_002L)));
            TestAwait.until(() -> {
                pollAll.run();
                return ticks.size() >= 2 && tradeRecords.size() >= 4;
            }, 5_000L, "second batch tick");

            assertThat(ticks).hasSize(2);
            MarketDataTick second = ticks.get(1).tick();
            assertThat(ticks.get(1).slot()).isEqualTo(SLOT);
            assertThat(second.symbolId()).isEqualTo(SYMBOL);
            assertThat(second.openPrice()).isEqualTo(105L);
            assertThat(second.highPrice()).isEqualTo(105L);
            assertThat(second.lowPrice()).isEqualTo(105L);
            assertThat(second.closePrice()).isEqualTo(105L);
            assertThat(second.totalQuantity()).isEqualTo(1L);
            assertThat(second.totalAmount()).isEqualTo(105L);
            assertThat(second.tradeCount()).isEqualTo(1);
            assertThat(second.timestampMicros())
                    .isEqualTo(tradeRecords.get(tradeRecords.size() - 1).executedAtMicros());
            assertThat(consumer.ticksReceived()).isEqualTo(2L);
            assertThat(consumer.statusJson())
                    .contains("\"stream\":1700", "\"ticks\":2", "\"lastSymbolId\":1");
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

    private static byte[] copyBytes(
            org.agrona.DirectBuffer buffer, int offset, int length) {
        byte[] payload = new byte[length];
        buffer.getBytes(offset, payload);
        return payload;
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
