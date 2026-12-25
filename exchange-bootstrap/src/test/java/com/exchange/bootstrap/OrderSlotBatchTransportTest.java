package com.exchange.bootstrap;

import static org.assertj.core.api.Assertions.assertThat;

import com.exchange.bootstrap.service.AeronOrderServer;
import com.exchange.bootstrap.service.AeronSettings;
import com.exchange.common.api.OrderRequest;
import com.exchange.common.history.HistoryEvent;
import com.exchange.common.history.HistorySink;
import com.exchange.common.history.TradeHistoryRecord;
import com.exchange.common.market.Side;
import com.exchange.common.rpc.AccountCommandBatchCodec;
import com.exchange.common.rpc.AccountCommandCodec;
import com.exchange.common.rpc.FreezeBatchRecordCodec;
import com.exchange.common.rpc.OrderHistoryBatchCodec;
import com.exchange.common.rpc.OrderIngressCodec;
import com.exchange.common.rpc.OrderRpcCodec;
import com.exchange.common.rpc.OrderResultBatchCodec;
import com.exchange.common.rpc.MarketDataTickCodec;
import com.exchange.common.rpc.OrderSlotBatchCodec;
import com.exchange.common.rpc.SettleAckBatchRecordCodec;
import com.exchange.common.rpc.SettleBatchRecordCodec;
import com.exchange.common.rpc.TradeHistoryBatchCodec;
import com.exchange.order.entrust.AsyncAccountPort;
import com.exchange.order.entrust.OrderService;
import com.exchange.transport.SlotStreamTopology;
import com.exchange.transport.aeron.AeronSupport;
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
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.LockSupport;
import org.agrona.concurrent.UnsafeBuffer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * Order Slot 分 lane 入站批次与结果/历史/Account 账单批量出口的 Aeron 集成验证：
 * insert/update 两个固定线程各自执行 WAL 下发的单列表批次，互不等待；
 * 一个入站批次产出的冻结/解冻账单与成交结算账单
 * 分别封装为批次，投递到 Account Freeze WAL / Account Settle WAL；结果帧与历史事件也分别
 * 按消息集批量发送/提交。
 */
class OrderSlotBatchTransportTest {

    private static final String CHANNEL = "aeron:ipc";
    private static final int SYMBOL = 1;
    private static final int SLOT = 1;

    @TempDir
    Path tempDir;

    @Test
    void executesOrderSlotListsAndOffersFreezeAndSettleBillsAsSeparateBatches() throws Exception {
        Path aeronDir = tempDir.resolve("aeron");
        Files.createDirectories(aeronDir);
        MediaDriver driver = MediaDriver.launch(new MediaDriver.Context()
                .aeronDirectoryName(aeronDir.toAbsolutePath().toString())
                .dirDeleteOnStart(true)
                .dirDeleteOnShutdown(true)
                .warnIfDirectoryExists(false));
        SlotStreamTopology topology = SlotStreamTopology.defaults();
        AeronSettings settings = new AeronSettings(aeronDir, CHANNEL, topology);
        List<List<byte[]>> freezeBatches = new ArrayList<>();
        List<FreezeBatchRecordCodec.Record> freezeRecords = new ArrayList<>();
        List<List<byte[]>> settleBatches = new ArrayList<>();
        List<SettleBatchRecordCodec.Record> settleRecords = new ArrayList<>();
        List<SettleAckBatchRecordCodec.Record> settleAckRecords = new ArrayList<>();
        List<List<byte[]>> resultBatches = new ArrayList<>();
        List<byte[]> resultFrames = new ArrayList<>();
        List<OrderHistoryBatchCodec.Batch> orderHistoryBatches = new ArrayList<>();
        List<TradeHistoryBatchCodec.Batch> tradeHistoryBatches = new ArrayList<>();
        List<MarketDataTickCodec.Decoded> marketDataTicks = new ArrayList<>();
        RecordingHistorySink history = new RecordingHistorySink();
        AeronOrderServer server = null;
        Subscription freezeSubscription = null;
        Subscription settleSubscription = null;
        Subscription settleAckSubscription = null;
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
            settleAckSubscription = aeron.addSubscription(
                    CHANNEL, settings.orderSettleAckStream());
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
                        byte[] payload = copyBytes(buffer, offset, length);
                        if (FreezeBatchRecordCodec.isRecord(payload)) {
                            freezeRecords.add(FreezeBatchRecordCodec.decode(payload));
                        } else {
                            freezeBatches.add(decodeAccountBatch(payload));
                        }
                    });
            FragmentAssembler settleAssembler = new FragmentAssembler(
                    (buffer, offset, length, header) -> {
                        byte[] payload = copyBytes(buffer, offset, length);
                        if (SettleBatchRecordCodec.isRecord(payload)) {
                            settleRecords.add(SettleBatchRecordCodec.decode(payload));
                        } else {
                            settleBatches.add(decodeAccountBatch(payload));
                        }
                    });
            FragmentAssembler settleAckAssembler = new FragmentAssembler(
                    (buffer, offset, length, header) -> settleAckRecords.add(
                            SettleAckBatchRecordCodec.decode(
                                    copyBytes(buffer, offset, length))));
            FragmentAssembler resultAssembler = new FragmentAssembler(
                    (buffer, offset, length, header) -> {
                        List<byte[]> frames = decodeResultBatch(
                                copyBytes(buffer, offset, length));
                        resultBatches.add(frames);
                        resultFrames.addAll(frames);
                    });
            FragmentAssembler orderHistoryAssembler = new FragmentAssembler(
                    (buffer, offset, length, header) -> orderHistoryBatches.add(
                            OrderHistoryBatchCodec.decode(copyBytes(buffer, offset, length))));
            FragmentAssembler tradeHistoryAssembler = new FragmentAssembler(
                    (buffer, offset, length, header) -> tradeHistoryBatches.add(
                            TradeHistoryBatchCodec.decode(copyBytes(buffer, offset, length))));
            FragmentAssembler marketDataAssembler = new FragmentAssembler(
                    (buffer, offset, length, header) -> marketDataTicks.add(
                            MarketDataTickCodec.decode(copyBytes(buffer, offset, length))));
            Subscription freezeSub = freezeSubscription;
            Subscription settleSub = settleSubscription;
            Subscription settleAckSub = settleAckSubscription;
            Subscription resultSub = resultSubscription;
            Subscription orderHistorySub = orderHistorySubscription;
            Subscription tradeHistorySub = tradeHistorySubscription;
            Subscription marketDataSub = marketDataSubscription;
            Runnable pollAll = () -> {
                freezeSub.poll(freezeAssembler, 16);
                settleSub.poll(settleAssembler, 16);
                settleAckSub.poll(settleAckAssembler, 16);
                resultSub.poll(resultAssembler, 64);
                orderHistorySub.poll(orderHistoryAssembler, 64);
                tradeHistorySub.poll(tradeHistoryAssembler, 64);
                marketDataSub.poll(marketDataAssembler, 64);
            };

            server = AeronOrderServer.start(
                    aeron, settings,
                    Map.of(SYMBOL, new OrderService.EngineSpec(4_096, 4_096, 0, 1)),
                    history);
            insertInbound = aeron.addPublication(CHANNEL, settings.orderInsertStream(SLOT));
            updateInbound = aeron.addPublication(CHANNEL, settings.orderUpdateStream(SLOT));
            AtomicLong nextSequence = new AtomicLong(1L);
            Publication insertInput = insertInbound;
            Publication updateInput = updateInbound;
            java.util.function.Consumer<List<byte[]>> sendInsert = payloads ->
                    sendBatch(insertInput, SLOT, OrderSlotBatchCodec.Lane.INSERT,
                            nextSequence, payloads);
            java.util.function.Consumer<List<byte[]>> sendUpdate = payloads ->
                    sendBatch(updateInput, SLOT, OrderSlotBatchCodec.Lane.UPDATE,
                            nextSequence, payloads);

            // ① 一个只有 3 条 newOrder 的 insert 批次直接执行。
            List<byte[]> threeOrders = List.of(
                    newOrder(1L, 10_001L, Side.BUY, 100L, 2L),
                    newOrder(2L, 10_002L, Side.BUY, 100L, 2L),
                    newOrder(3L, 10_003L, Side.BUY, 100L, 2L));
            sendInsert.accept(threeOrders);
            awaitBatchCount(freezeBatches, 1, pollAll, 5_000L, "first submit-only batch");
            assertThat(freezeBatches).hasSize(1);
            assertThat(orderIds(freezeBatches.get(0), AccountCommandCodec.Freeze.class))
                    .containsExactly(1L, 2L, 3L);
            assertThat(settleBatches).isEmpty();

            // ② insert 批次上限 1000 条；整批经 Aeron 分片重组后对应一个 1000 条冻结批次。
            List<byte[]> thousandOrders = new ArrayList<>(1_000);
            for (int i = 0; i < 1_000; i++) {
                long orderId = 1_000L + i;
                thousandOrders.add(newOrder(orderId, 20_000L + i, Side.BUY, 100L, 1L));
            }
            sendInsert.accept(thousandOrders);
            awaitBatchCount(freezeBatches, 2, pollAll, 5_000L, "1000-record freeze batch");
            assertThat(freezeBatches.get(1)).hasSize(1_000);
            assertThat(orderIds(freezeBatches.get(1), AccountCommandCodec.Freeze.class))
                    .containsExactlyElementsOf(
                            java.util.stream.LongStream.range(1_000L, 2_000L).boxed().toList());
            assertThat(settleBatches).isEmpty();

            // ③ insert 队列让卖单挂簿，update 队列收到 ACK 后撮合；两条 lane 各走各的入口。
            sendInsert.accept(
                    List.of(newOrder(5_000L, 50_000L, Side.SELL, 100L, 10L)));
            awaitBatchCount(freezeBatches, 3, pollAll, 5_000L, "resting sell freeze");
            assertThat(orderIds(freezeBatches.get(2), AccountCommandCodec.Freeze.class))
                    .containsExactly(5_000L);

            sendUpdate.accept(List.of(freezeAck(5_000L, 50_000L)));
            awaitResultCount(resultFrames, 1, pollAll, 5_000L, "sell freeze ACK result");

            sendInsert.accept(
                    List.of(newOrder(6_000L, 60_000L, Side.BUY, 100L, 10L)));
            awaitBatchCount(freezeBatches, 4, pollAll, 5_000L, "pending buy freeze");
            assertThat(orderIds(freezeBatches.get(3), AccountCommandCodec.Freeze.class))
                    .containsExactly(6_000L);

            // ACK 成功后的撮合结算与随后 insert 队列的新单冻结在两条 lane 上分别发出。
            sendUpdate.accept(List.of(freezeAck(6_000L, 60_000L)));
            TestAwait.until(() -> {
                pollAll.run();
                return settleBatches.size() >= 1 && resultFrames.size() >= 2;
            }, 5_000L, "settle and ACK result from update lane");

            List<AccountCommandCodec.Command> settles = decode(settleBatches.get(0));
            assertThat(settles).hasSize(2).allSatisfy(command ->
                    assertThat(command).isInstanceOf(AccountCommandCodec.SettleFill.class));
            AccountCommandCodec.SettleFill buyerLeg =
                    (AccountCommandCodec.SettleFill) settles.get(0);
            AccountCommandCodec.SettleFill sellerLeg =
                    (AccountCommandCodec.SettleFill) settles.get(1);
            assertThat(buyerLeg.tradeId()).isEqualTo(sellerLeg.tradeId());
            assertThat(buyerLeg).isEqualTo(new AccountCommandCodec.SettleFill(
                    60_000L, buyerLeg.tradeId(), 6_000L, 1, 1_000L, 0, 10L));
            assertThat(sellerLeg).isEqualTo(new AccountCommandCodec.SettleFill(
                    50_000L, buyerLeg.tradeId(), 5_000L, 0, 10L, 1, 1_000L));

            sendInsert.accept(
                    List.of(newOrder(7_000L, 70_000L, Side.BUY, 100L, 1L)));
            awaitBatchCount(freezeBatches, 5, pollAll, 5_000L, "pending 7000 freeze");
            assertThat(freezeBatches.get(4)).hasSize(1);
            assertThat(orderIds(freezeBatches.get(4), AccountCommandCodec.Freeze.class))
                    .containsExactly(7_000L);

            // ④ update 单列表内按序混杂 freezeAck 与 cancelOrder：先 ACK 再撤单；
            //    撤单产生的 Release 属于 settle 流（3101），不再发到冻结队列（3100）。
            sendUpdate.accept(List.of(
                    freezeAck(7_000L, 70_000L),
                    OrderIngressCodec.encodeCancel(
                            1_000_007L, 7_000L, 70_000L, SYMBOL)));
            TestAwait.until(() -> {
                pollAll.run();
                return settleBatches.size() >= 2 && resultFrames.size() >= 4
                        && orderHistoryBatches.stream()
                                .flatMap(batch -> batch.records().stream()).count() >= 3
                        && tradeHistoryBatches.stream()
                                .flatMap(batch -> batch.records().stream()).count() >= 1;
            }, 5_000L, "release bill batch and cancel results");
            assertThat(settleBatches).hasSize(2);
            assertThat(decode(settleBatches.get(1))).containsExactly(
                    new AccountCommandCodec.Release(70_000L, 7_000L, 1, 100L));
            assertThat(freezeBatches).hasSize(5);
            assertThat(resultBatches).hasSize(3);
            assertThat(resultBatches.get(2)).hasSize(2);
            assertThat(resultFrames).hasSize(4);
            // 成交走专用成交历史出口，不再经过通用 HistorySink（本场景没有拒绝事件）。
            assertThat(history.batches).isEmpty();
            assertThat(tradeHistoryBatches).hasSize(1);
            assertThat(tradeHistoryBatches.get(0).slot()).isEqualTo(SLOT);
            assertThat(tradeHistoryBatches.get(0).records()).hasSize(1);
            TradeHistoryRecord trade = tradeHistoryBatches.get(0).records().get(0);
            assertThat(trade.tradeId()).isEqualTo(buyerLeg.tradeId());
            assertThat(trade.takerOrderId()).isEqualTo(6_000L);
            assertThat(trade.makerOrderId()).isEqualTo(5_000L);
            assertThat(trade.symbolId()).isEqualTo(SYMBOL);
            assertThat(trade.price()).isEqualTo(100L);
            assertThat(trade.quantity()).isEqualTo(10L);
            assertThat(trade.amount()).isEqualTo(1_000L);
            assertThat(trade.takerSide()).isEqualTo(Side.BUY.code());
            assertThat(trade.executedAtMicros()).isPositive();
            assertThat(orderHistoryBatches).allSatisfy(batch -> {
                assertThat(batch.slot()).isEqualTo(SLOT);
                assertThat(OrderHistoryBatchCodec.isBatch(
                        OrderHistoryBatchCodec.encode(SLOT, batch.records()))).isTrue();
            });
            java.util.List<com.exchange.common.history.OrderHistoryRecord> archived =
                    orderHistoryBatches.stream()
                            .flatMap(batch -> batch.records().stream()).toList();
            assertThat(archived).extracting(com.exchange.common.history.OrderHistoryRecord::orderId)
                    .containsExactlyInAnyOrder(5_000L, 6_000L, 7_000L);
            com.exchange.common.history.OrderHistoryRecord makerHistory = archived.stream()
                    .filter(record -> record.orderId() == 5_000L).findFirst().orElseThrow();
            assertThat(makerHistory.status()).isEqualTo((byte) 2);
            assertThat(makerHistory.filledQuantity()).isEqualTo(10L);
            assertThat(makerHistory.remainingQuantity()).isZero();
            com.exchange.common.history.OrderHistoryRecord takerHistory = archived.stream()
                    .filter(record -> record.orderId() == 6_000L).findFirst().orElseThrow();
            assertThat(takerHistory.status()).isEqualTo((byte) 2);
            com.exchange.common.history.OrderHistoryRecord canceledHistory = archived.stream()
                    .filter(record -> record.orderId() == 7_000L).findFirst().orElseThrow();
            assertThat(canceledHistory.status()).isEqualTo((byte) 3);
            assertThat(canceledHistory.remainingQuantity()).isEqualTo(1L);

            assertThat(server.handledCount(SLOT)).isEqualTo(1_010L);
            assertThat(server.newOrderCount(SLOT)).isEqualTo(1_006L);
            assertThat(server.droppedMessageCount(SLOT)).isZero();
            assertThat(freezeBatches).hasSize(5);
            assertThat(settleBatches).hasSize(2);
            // 每个 update 入站批次都产出一条 settle 批次记录（末条序列号 + 消费消息数），
            // 包括未产生结算命令的第三批（freezeAck + cancel 共 2 条）。
            TestAwait.until(() -> {
                pollAll.run();
                return settleRecords.size() >= 3;
            }, 5_000L, "settle batch record for every update batch");
            assertThat(settleRecords).containsExactly(
                    new SettleBatchRecordCodec.Record(SLOT, 4L, 1),
                    new SettleBatchRecordCodec.Record(SLOT, 6L, 1),
                    new SettleBatchRecordCodec.Record(SLOT, 8L, 2));
            // 每个 update 批次按实际出现的原始消息类型（CANCEL/FREEZE_ACK）
            // 在独立 settle ack 控制流出确认记录；混合批次产生两个条目。
            TestAwait.until(() -> {
                pollAll.run();
                return settleAckRecords.size() >= 3;
            }, 5_000L, "settle ack record for every update batch and message type");
            assertThat(settleAckRecords).containsExactly(
                    new SettleAckBatchRecordCodec.Record(List.of(
                            new SettleAckBatchRecordCodec.Entry(
                                    SLOT, SettleAckBatchRecordCodec.MsgType.FREEZE_ACK, 4L))),
                    new SettleAckBatchRecordCodec.Record(List.of(
                            new SettleAckBatchRecordCodec.Entry(
                                    SLOT, SettleAckBatchRecordCodec.MsgType.FREEZE_ACK, 6L))),
                    new SettleAckBatchRecordCodec.Record(List.of(
                            new SettleAckBatchRecordCodec.Entry(
                                    SLOT, SettleAckBatchRecordCodec.MsgType.CANCEL, 8L),
                            new SettleAckBatchRecordCodec.Entry(
                                    SLOT, SettleAckBatchRecordCodec.MsgType.FREEZE_ACK, 8L))));
            // 每个 insert 入站批次都产出一条 freeze 批次记录（末条序列号 + 消费消息数）。
            TestAwait.until(() -> {
                pollAll.run();
                return freezeRecords.size() >= 5;
            }, 5_000L, "freeze batch record for every insert batch");
            assertThat(freezeRecords).containsExactly(
                    new FreezeBatchRecordCodec.Record(SLOT, 1L, 3),
                    new FreezeBatchRecordCodec.Record(SLOT, 2L, 1_000),
                    new FreezeBatchRecordCodec.Record(SLOT, 3L, 1),
                    new FreezeBatchRecordCodec.Record(SLOT, 5L, 1),
                    new FreezeBatchRecordCodec.Record(SLOT, 7L, 1));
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
            closeQuietly(settleAckSubscription);
            closeQuietly(settleSubscription);
            closeQuietly(freezeSubscription);
            driver.close();
        }
    }

    @Test
    void separatesInsertUpdateLaneTradeHistoryAndIgnoresCancelBeforeFreezeAck() throws Exception {
        Path aeronDir = tempDir.resolve("aeron-lanes");
        Files.createDirectories(aeronDir);
        MediaDriver driver = MediaDriver.launch(new MediaDriver.Context()
                .aeronDirectoryName(aeronDir.toAbsolutePath().toString())
                .dirDeleteOnStart(true)
                .dirDeleteOnShutdown(true)
                .warnIfDirectoryExists(false));
        SlotStreamTopology topology = SlotStreamTopology.defaults();
        AeronSettings settings = new AeronSettings(aeronDir, CHANNEL, topology);
        List<List<byte[]>> freezeBatches = new ArrayList<>();
        List<FreezeBatchRecordCodec.Record> freezeRecords = new ArrayList<>();
        List<List<byte[]>> settleBatches = new ArrayList<>();
        List<SettleBatchRecordCodec.Record> settleRecords = new ArrayList<>();
        List<List<byte[]>> resultBatches = new ArrayList<>();
        List<byte[]> resultFrames = new ArrayList<>();
        List<OrderHistoryBatchCodec.Batch> orderHistoryBatches = new ArrayList<>();
        List<TradeHistoryBatchCodec.Batch> tradeHistoryBatches = new ArrayList<>();
        List<MarketDataTickCodec.Decoded> marketDataTicks = new ArrayList<>();
        RecordingHistorySink history = new RecordingHistorySink();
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
                        byte[] payload = copyBytes(buffer, offset, length);
                        if (FreezeBatchRecordCodec.isRecord(payload)) {
                            freezeRecords.add(FreezeBatchRecordCodec.decode(payload));
                        } else {
                            freezeBatches.add(decodeAccountBatch(payload));
                        }
                    });
            FragmentAssembler settleAssembler = new FragmentAssembler(
                    (buffer, offset, length, header) -> {
                        byte[] payload = copyBytes(buffer, offset, length);
                        if (SettleBatchRecordCodec.isRecord(payload)) {
                            settleRecords.add(SettleBatchRecordCodec.decode(payload));
                        } else {
                            settleBatches.add(decodeAccountBatch(payload));
                        }
                    });
            FragmentAssembler resultAssembler = new FragmentAssembler(
                    (buffer, offset, length, header) -> {
                        List<byte[]> frames = decodeResultBatch(
                                copyBytes(buffer, offset, length));
                        resultBatches.add(frames);
                        resultFrames.addAll(frames);
                    });
            FragmentAssembler orderHistoryAssembler = new FragmentAssembler(
                    (buffer, offset, length, header) -> orderHistoryBatches.add(
                            OrderHistoryBatchCodec.decode(copyBytes(buffer, offset, length))));
            FragmentAssembler tradeHistoryAssembler = new FragmentAssembler(
                    (buffer, offset, length, header) -> tradeHistoryBatches.add(
                            TradeHistoryBatchCodec.decode(copyBytes(buffer, offset, length))));
            FragmentAssembler marketDataAssembler = new FragmentAssembler(
                    (buffer, offset, length, header) -> marketDataTicks.add(
                            MarketDataTickCodec.decode(copyBytes(buffer, offset, length))));
            Subscription freezeSub = freezeSubscription;
            Subscription settleSub = settleSubscription;
            Subscription resultSub = resultSubscription;
            Subscription orderHistorySub = orderHistorySubscription;
            Subscription tradeHistorySub = tradeHistorySubscription;
            Subscription marketDataSub = marketDataSubscription;
            Runnable pollAll = () -> {
                freezeSub.poll(freezeAssembler, 16);
                settleSub.poll(settleAssembler, 16);
                resultSub.poll(resultAssembler, 64);
                orderHistorySub.poll(orderHistoryAssembler, 64);
                tradeHistorySub.poll(tradeHistoryAssembler, 64);
                marketDataSub.poll(marketDataAssembler, 64);
            };

            server = AeronOrderServer.start(
                    aeron, settings,
                    Map.of(SYMBOL, new OrderService.EngineSpec(4_096, 4_096, 0, 1)),
                    history);
            insertInbound = aeron.addPublication(CHANNEL, settings.orderInsertStream(SLOT));
            updateInbound = aeron.addPublication(CHANNEL, settings.orderUpdateStream(SLOT));
            AtomicLong nextSequence = new AtomicLong(1L);
            Publication insertInput = insertInbound;
            Publication updateInput = updateInbound;
            java.util.function.Consumer<List<byte[]>> sendInsert = payloads ->
                    sendBatch(insertInput, SLOT, OrderSlotBatchCodec.Lane.INSERT,
                            nextSequence, payloads);
            java.util.function.Consumer<List<byte[]>> sendUpdate = payloads ->
                    sendBatch(updateInput, SLOT, OrderSlotBatchCodec.Lane.UPDATE,
                            nextSequence, payloads);

            // 先挂一张卖单，供后续 update 线程的 ACK 撮合产生 trade history。
            sendInsert.accept(
                    List.of(newOrder(100L, 1_000L, Side.SELL, 100L, 10L)));
            awaitBatchCount(freezeBatches, 1, pollAll, 5_000L, "resting sell freeze");
            sendUpdate.accept(List.of(freezeAck(100L, 1_000L)));
            awaitResultFor(resultFrames, 1_000_100L, pollAll, 5_000L, "resting sell ACK");

            // update 入口内先处理未知订单的 cancel，再插入订单；之后在同一份 update 批次
            // 内按序执行“pending 状态 cancel → freezeAck”。两次 cancel 都必须被忽略，且不能
            // 把订单标记为 cancelRequested，随后 ACK 仍须正常受理。
            sendUpdate.accept(List.of(
                    OrderIngressCodec.encodeCancel(9_000_200L, 200L, 2_000L, SYMBOL)));
            awaitHandled(server, 3L, pollAll);
            // 让 cancel 批次完整结束，再创建 pending，确保下面验证的是“未知状态撤单”。
            TestAwait.sleep(100L);
            sendInsert.accept(List.of(newOrder(200L, 2_000L, Side.SELL, 101L, 5L)));
            awaitBatchCount(freezeBatches, 2, pollAll, 5_000L, "pending cancel target freeze");
            sendUpdate.accept(List.of(
                    OrderIngressCodec.encodeCancel(9_000_202L, 200L, 2_000L, SYMBOL),
                    freezeAck(200L, 2_000L)));
            awaitResultFor(resultFrames, 1_000_200L, pollAll, 5_000L, "ACK after ignored cancel");

            sendInsert.accept(List.of(newOrder(400L, 4_000L, Side.BUY, 100L, 4L)));
            awaitBatchCount(freezeBatches, 3, pollAll, 5_000L, "taker freeze");

            // update 处理 ACK400 产生成交历史与结算；insert 同时处理数量为 0 的新单并产生拒绝。
            // 两类历史分别走成交专用流和通用 HistorySink（仅拒绝/资金流水）。
            sendUpdate.accept(List.of(freezeAck(400L, 4_000L)));
            sendInsert.accept(List.of(newOrder(500L, 5_000L, Side.BUY, 100L, 0L)));
            TestAwait.until(() -> {
                pollAll.run();
                return resultFrames.stream().anyMatch(frame ->
                                OrderRpcCodec.decodeResultFrame(frame).correlationId()
                                        == 1_000_400L)
                        && resultFrames.stream().anyMatch(frame ->
                                OrderRpcCodec.decodeResultFrame(frame).correlationId()
                                        == 1_000_500L)
                        && history.batches.size() >= 1
                        && tradeHistoryBatches.stream()
                                .flatMap(batch -> batch.records().stream()).count() >= 1;
            }, 7_000L, "insert/update lane results and separate history");
            assertThat(resultBatches).isNotEmpty();

            // 已经处理过 FREEZE_ACK 的订单才可以撤销：释放冻结并返回撤单终态；
            // Release 与 SettleFill 合并走 settle 流（3101）。
            sendUpdate.accept(List.of(OrderIngressCodec.encodeCancel(
                    9_000_201L, 200L, 2_000L, SYMBOL)));
            awaitResultFor(resultFrames, 9_000_201L, pollAll, 5_000L, "valid cancel after ACK");
            awaitBatchCount(settleBatches, 2, pollAll, 5_000L, "valid cancel release batch");

            Map<Long, com.exchange.common.api.OrderResult> results = new java.util.HashMap<>();
            for (byte[] frame : resultFrames) {
                OrderRpcCodec.CorrelatedResult decoded = OrderRpcCodec.decodeResultFrame(frame);
                results.put(decoded.correlationId(), decoded.result());
            }
            assertThat(results).containsOnlyKeys(
                    1_000_100L, 1_000_200L, 1_000_400L, 1_000_500L, 9_000_201L);
            assertThat(results.get(1_000_100L).accepted()).isTrue();
            assertThat(results.get(1_000_200L).accepted()).isTrue();
            assertThat(results.get(1_000_200L).status())
                    .isEqualTo(com.exchange.common.market.OrderStatus.NEW.code());
            assertThat(results.get(1_000_400L).accepted()).isTrue();
            assertThat(results.get(1_000_500L).accepted()).isFalse();
            assertThat(results.get(9_000_201L).status())
                    .isEqualTo(com.exchange.common.market.OrderStatus.CANCELED.code());
            assertThat(results).doesNotContainKeys(9_000_200L, 9_000_202L);

            assertThat(freezeBatches).hasSize(3);
            assertThat(settleBatches).hasSize(2);
            assertThat(decode(settleBatches.get(0))).hasSize(2).allSatisfy(command ->
                    assertThat(command).isInstanceOf(AccountCommandCodec.SettleFill.class));
            assertThat(decode(settleBatches.get(1))).containsExactly(
                    new AccountCommandCodec.Release(2_000L, 200L, 0, 5L));
            TestAwait.until(() -> {
                pollAll.run();
                return orderHistoryBatches.stream()
                        .flatMap(batch -> batch.records().stream()).count() >= 2;
            }, 5_000L, "finished-order history batches");
            java.util.List<com.exchange.common.history.OrderHistoryRecord> archived =
                    orderHistoryBatches.stream()
                            .flatMap(batch -> batch.records().stream()).toList();
            assertThat(archived).extracting(com.exchange.common.history.OrderHistoryRecord::orderId)
                    .containsExactlyInAnyOrder(400L, 200L);
            assertThat(archived).filteredOn(record -> record.orderId() == 400L)
                    .singleElement().satisfies(record -> {
                        assertThat(record.status()).isEqualTo((byte) 2);
                        assertThat(record.filledQuantity()).isEqualTo(4L);
                        assertThat(record.remainingQuantity()).isZero();
                    });
            assertThat(archived).filteredOn(record -> record.orderId() == 200L)
                    .singleElement().satisfies(record -> {
                        assertThat(record.status()).isEqualTo((byte) 3);
                        assertThat(record.filledQuantity()).isZero();
                        assertThat(record.remainingQuantity()).isEqualTo(5L);
                    });
            // 通用 HistorySink 只收到 insert 的拒绝事件；成交在专用 tradeHistoryBatches 中。
            assertThat(history.batches).hasSize(1);
            assertThat(history.batches.stream()
                    .flatMap(List::stream)
                    .filter(event -> event.kind == HistoryEvent.REJECT)
                    .count()).isEqualTo(1L);
            assertThat(tradeHistoryBatches).hasSize(1);
            assertThat(tradeHistoryBatches.get(0).records()).singleElement().satisfies(trade -> {
                assertThat(trade.price()).isEqualTo(100L);
                assertThat(trade.quantity()).isEqualTo(4L);
                assertThat(trade.amount()).isEqualTo(400L);
                assertThat(trade.takerOrderId()).isEqualTo(400L);
                assertThat(trade.makerOrderId()).isEqualTo(100L);
            });
            assertThat(server.handledCount(SLOT)).isEqualTo(10L);
            assertThat(server.newOrderCount(SLOT)).isEqualTo(4L);
            assertThat(server.droppedMessageCount(SLOT)).isZero();
            TestAwait.until(() -> {
                pollAll.run();
                return settleRecords.size() >= 5;
            }, 5_000L, "settle batch record for every update batch");
            assertThat(settleRecords).containsExactly(
                    new SettleBatchRecordCodec.Record(SLOT, 2L, 1),
                    new SettleBatchRecordCodec.Record(SLOT, 3L, 1),
                    new SettleBatchRecordCodec.Record(SLOT, 5L, 2),
                    new SettleBatchRecordCodec.Record(SLOT, 7L, 1),
                    new SettleBatchRecordCodec.Record(SLOT, 9L, 1));
            // 包括无冻结命令产出的第 4 个 insert 批次（qty=0 被拒绝）也返回 freeze 批次记录。
            TestAwait.until(() -> {
                pollAll.run();
                return freezeRecords.size() >= 4;
            }, 5_000L, "freeze batch record for every insert batch");
            assertThat(freezeRecords).containsExactly(
                    new FreezeBatchRecordCodec.Record(SLOT, 1L, 1),
                    new FreezeBatchRecordCodec.Record(SLOT, 4L, 1),
                    new FreezeBatchRecordCodec.Record(SLOT, 6L, 1),
                    new FreezeBatchRecordCodec.Record(SLOT, 8L, 1));
            AeronOrderServer readyServer = server;
            TestAwait.until(() -> {
                String timing = readyServer.laneTimingJson();
                return timing.contains(
                        "\"slot\":1,\"lane\":\"insert\",\"executions\":4,\"records\":4,")
                        && timing.contains(
                        "\"slot\":1,\"lane\":\"update\",\"executions\":5,\"records\":6,");
            }, 3_000L, "both fixed lanes record their batch execution timing");
            String timing = server.laneTimingJson();
            assertThat(timing).contains(
                    "\"slot\":0,\"lane\":\"insert\",\"executions\":0,\"records\":0,",
                    "\"scope\":\"lane task wall time",
                    "\"unit\":\"milliseconds\"",
                    "\"summary\":{\"insert\":{\"executions\":4,\"records\":4,",
                    "\"update\":{\"executions\":5,\"records\":6,");
            assertThat(timing).doesNotContain(
                    "order-slot-1-aeron.", "freeze_ack_update_order", "matching.engine");
            String flowTiming = server.flowTimingJson();
            assertThat(flowTiming).contains(
                    "\"service\":\"order\"",
                    "\"flow\":\"order.insert.newOrder\",\"slot\":1,\"count\":4,",
                    "\"flow\":\"order.update.freezeAck\",\"slot\":1,\"count\":3,",
                    "\"flow\":\"order.update.cancel\",\"slot\":1,\"count\":3,",
                    "{\"flow\":\"order.insert.newOrder\",\"count\":4,",
                    "{\"flow\":\"order.update.freezeAck\",\"count\":3,",
                    "{\"flow\":\"order.update.cancel\",\"count\":3,");
            assertThat(flowTiming).contains("\"unit\":\"milliseconds\"");
            assertThat(flowTiming).contains(
                    "\"elapsedMs\":",
                    "\"coarse\":[{\"flow\":\"order.insert\"",
                    "\"flow\":\"order.update\"",
                    "\"threads\":[{\"slot\":0,\"lane\":\"insert\",\"thread\":\"order-slot-0-insert\"");
            assertThat(flowTiming).doesNotContain(
                    "\"breakdownSampleEvery\"",
                    "\"breakdown\"",
                    "\"breakdownSummary\"",
                    "order-lane.",
                    "order-update.handler.",
                    "order-update.trade.",
                    "order-update.dispatch.decode",
                    "order-update.settleFill.encode", "order-update.resultFrame.encode");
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

    private static void sendBatch(
            Publication publication, int slot, OrderSlotBatchCodec.Lane lane,
            AtomicLong nextSequence, List<byte[]> payloads) {
        // 一个批次记录只取一个序列号，批内 payload 不再逐条分配序列号。
        offer(publication, OrderSlotBatchCodec.encodePayloads(
                slot, lane, nextSequence.getAndIncrement(), payloads));
    }

    private static void awaitHandled(
            AeronOrderServer server, long target, Runnable pollAll) {
        TestAwait.until(() -> {
            pollAll.run();
            return server.handledCount(SLOT) >= target;
        }, 5_000L, "handled count to reach " + target);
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

    private static List<byte[]> decodeAccountBatch(byte[] payload) {
        assertThat(AccountCommandBatchCodec.isBatch(payload))
                .as("Order Slot 必须使用 AccountCommandBatch 信封发送账单")
                .isTrue();
        return AccountCommandBatchCodec.decode(payload);
    }

    private static List<byte[]> decodeResultBatch(byte[] payload) {
        assertThat(OrderResultBatchCodec.isBatch(payload))
                .as("Order Slot 结果流必须使用 OrderResultBatch 信封")
                .isTrue();
        return OrderResultBatchCodec.decode(payload);
    }

    private static List<AccountCommandCodec.Command> decode(List<byte[]> commands) {
        return commands.stream().map(AccountCommandCodec::decode).toList();
    }

    private static <T extends AccountCommandCodec.Command> List<Long> orderIds(
            List<byte[]> commands, Class<T> type) {
        List<Long> ids = new ArrayList<>();
        for (AccountCommandCodec.Command command : decode(commands)) {
            assertThat(command).isInstanceOf(type);
            long orderId = switch (command) {
                case AccountCommandCodec.Freeze freeze -> freeze.orderId();
                case AccountCommandCodec.Release release -> release.orderId();
                case AccountCommandCodec.SettleFill settle -> settle.orderId();
                case AccountCommandCodec.Deposit deposit -> 0L;
            };
            ids.add(orderId);
        }
        return ids;
    }

    private static void awaitBatchCount(
            List<List<byte[]>> batches, int target, Runnable pollAll,
            long timeoutMillis, String description) {
        TestAwait.until(() -> {
            pollAll.run();
            return batches.size() >= target;
        }, timeoutMillis, description);
    }

    private static void awaitResultCount(
            List<byte[]> resultFrames, int target, Runnable pollAll,
            long timeoutMillis, String description) {
        TestAwait.until(() -> {
            pollAll.run();
            return resultFrames.size() >= target;
        }, timeoutMillis, description);
    }

    private static void awaitResultFor(
            List<byte[]> resultFrames, long correlationId, Runnable pollAll,
            long timeoutMillis, String description) {
        TestAwait.until(() -> {
            pollAll.run();
            return resultFrames.stream().anyMatch(frame ->
                    OrderRpcCodec.decodeResultFrame(frame).correlationId() == correlationId);
        }, timeoutMillis, description);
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

    /** 只通过 onBatch 接收历史事件；若 Order Slot 仍逐条回调会直接失败。 */
    private static final class RecordingHistorySink implements HistorySink {
        private final List<List<HistoryEvent>> batches = new ArrayList<>();

        @Override
        public void onBatch(List<HistoryEvent> events) {
            batches.add(new ArrayList<>(events));
        }

        @Override
        public void onTrade(
                long tradeId, int symbolId, long price, long quantity, long amount,
                long takerOrderId, long makerOrderId, byte takerSide, long executedAtMicros) {
            throw new AssertionError("history event must arrive through onBatch");
        }

        @Override
        public void onOrder(
                long orderId, long userId, int symbolId, byte side, byte status,
                long price, long quantity, long filledQuantity, long remainingQuantity,
                long createdAtMicros, long updatedAtMicros) {
            throw new AssertionError("history event must arrive through onBatch");
        }

        @Override
        public void onReject(
                long orderId, long userId, int symbolId, byte side, byte reason,
                long price, long quantity, long failedAtMicros) {
            throw new AssertionError("history event must arrive through onBatch");
        }

        @Override
        public void onFundsFlow(
                long userId, int accountId, byte op, long orderId, long tradeId,
                long amount, long availableAfter, long frozenAfter, long occurredAtMicros) {
            throw new AssertionError("history event must arrive through onBatch");
        }
    }

}
