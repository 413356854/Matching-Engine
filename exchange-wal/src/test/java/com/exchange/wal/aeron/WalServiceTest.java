package com.exchange.wal.aeron;

import static org.assertj.core.api.Assertions.assertThat;

import com.exchange.common.api.OrderRequest;
import com.exchange.common.market.Side;
import com.exchange.common.rpc.AccountCommandBatchCodec;
import com.exchange.common.rpc.AccountCommandCodec;
import com.exchange.common.rpc.FreezeAckBatchRecordCodec;
import com.exchange.common.rpc.FreezeBatchRecordCodec;
import com.exchange.common.rpc.OrderIngressCodec;
import com.exchange.common.rpc.OrderSlotBatchCodec;
import com.exchange.common.rpc.SettleAckBatchRecordCodec;
import com.exchange.common.rpc.SettleBatchRecordCodec;
import com.exchange.common.rpc.SlotWalEnvelope;
import com.exchange.transport.SlotStreamTopology;
import com.exchange.transport.aeron.AeronSupport;
import com.exchange.wal.MessageWalKind;
import com.exchange.wal.MessageWalWriter;
import com.exchange.wal.MessageWalReader;
import com.exchange.wal.WalBatchRecord;
import com.exchange.wal.WalReadResult;
import com.exchange.wal.WalRecord;
import com.exchange.wal.consumed.WalConsumedFiles;
import com.exchange.wal.consumed.WalConsumedCommit;
import com.exchange.wal.consumed.WalConsumedCommitLog;
import com.exchange.wal.consumed.WalConsumedMsgType;
import com.exchange.wal.consumed.WalConsumedProgress;
import com.exchange.wal.consumed.WalConsumedTracker;
import com.exchange.wal.metrics.QueueMetricsRegistry;
import com.exchange.wal.metrics.QueueSnapshot;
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
import java.util.concurrent.locks.LockSupport;
import java.util.function.BooleanSupplier;
import org.agrona.concurrent.UnsafeBuffer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * WAL 服务端到端：两个 WAL 队列按 slot(pairId)/slot(userId) 路由，写 WAL 文件后分发，
 * 每个队列独立 AtomicLong 序列号，重启后序列号从 WAL 续延。
 */
class WalServiceTest {

    private static final String CHANNEL = "aeron:ipc";
    private static final int SLOTS = 2;

    @TempDir
    Path tempDir;

    @Test
    void registersAllOrderAndAccountWalQueueMetricsAndUnregistersOnClose() throws Exception {
        Path aeronDir = tempDir.resolve("aeron");
        Files.createDirectories(aeronDir);
        MediaDriver driver = MediaDriver.launch(new MediaDriver.Context()
                .aeronDirectoryName(aeronDir.toAbsolutePath().toString())
                .dirDeleteOnStart(true)
                .dirDeleteOnShutdown(true)
                .warnIfDirectoryExists(false));
        Path walRoot = tempDir.resolve("wal");
        try (Aeron aeron = AeronSupport.connect(aeronDir)) {
            WalService service = WalService.start(
                    aeron, CHANNEL, SlotStreamTopology.defaults(), walRoot);
            try {
                List<QueueSnapshot> snapshot = QueueMetricsRegistry.snapshot();
                List<String> names = snapshot.stream().map(QueueSnapshot::name).toList();
                assertThat(names).contains(
                        "wal-order-queue-records",
                        "wal-order-queue-persisted-records",
                        "wal-order-queue-distributed-records",
                        "wal-account-queue-records",
                        "wal-account-queue-persisted-records",
                        "wal-account-queue-distributed-records",
                        "wal-freeze-ack-watermark-records",
                        "wal-freeze-watermark-records",
                        "wal-settle-watermark-records",
                        "wal-errors",
                        "wal-consumed-progress-queue");
                for (int slot = 0; slot < SLOTS; slot++) {
                    assertThat(names).contains(
                            "wal-order-slot-" + slot + "-records",
                            "wal-order-slot-" + slot + "-writer-pending-records",
                            "wal-order-slot-" + slot + "-ring",
                            "wal-account-slot-" + slot + "-records",
                            "wal-account-slot-" + slot + "-writer-pending-records",
                            "wal-account-slot-" + slot + "-ring");
                }
                QueueSnapshot pending = snapshot.stream()
                        .filter(queue -> queue.name()
                                .equals("wal-order-slot-0-writer-pending-records"))
                        .findFirst()
                        .orElseThrow();
                assertThat(pending.capacity()).isEqualTo(MessageWalWriter.FORCE_BATCH_RECORDS);
                assertThat(pending.size()).isZero();
                QueueSnapshot ring = snapshot.stream()
                        .filter(queue -> queue.name().equals("wal-order-slot-0-ring"))
                        .findFirst()
                        .orElseThrow();
                assertThat(ring.capacity()).isEqualTo(1_024);
                QueueSnapshot consumedQueue = snapshot.stream()
                        .filter(queue -> queue.name()
                                .equals("wal-consumed-progress-queue"))
                        .findFirst()
                        .orElseThrow();
                assertThat(consumedQueue.capacity())
                        .isEqualTo(WalConsumedTracker.DEFAULT_RING_CAPACITY);
                assertThat(consumedQueue.size()).isZero();
                QueueSnapshot watermark = snapshot.stream()
                        .filter(queue -> queue.name()
                                .equals("wal-freeze-ack-watermark-records"))
                        .findFirst()
                        .orElseThrow();
                // 消费线程每轮先占位后返还，快照可能恰好落在占位窗口内，因此允许最多一个占位量
                // 的瞬时下探；稳态值见各水位用例。
                assertThat(watermark.size()).isBetween(
                        (long) (WalService.DEFAULT_FREEZE_ACK_WATERMARK
                                - WalService.FREEZE_ACK_WATERMARK_RESERVE_RECORDS),
                        (long) WalService.DEFAULT_FREEZE_ACK_WATERMARK);
                assertThat(watermark.capacity()).isEqualTo(-1);
                QueueSnapshot freezeWatermark = snapshot.stream()
                        .filter(queue -> queue.name()
                                .equals("wal-freeze-watermark-records"))
                        .findFirst()
                        .orElseThrow();
                assertThat(freezeWatermark.size()).isBetween(
                        (long) (WalService.DEFAULT_FREEZE_WATERMARK
                                - WalService.FREEZE_WATERMARK_RESERVE_RECORDS),
                        (long) WalService.DEFAULT_FREEZE_WATERMARK);
                assertThat(freezeWatermark.capacity()).isEqualTo(-1);
                QueueSnapshot settleWatermark = snapshot.stream()
                        .filter(queue -> queue.name()
                                .equals("wal-settle-watermark-records"))
                        .findFirst()
                        .orElseThrow();
                assertThat(settleWatermark.size()).isBetween(
                        (long) (WalService.DEFAULT_SETTLE_WATERMARK
                                - WalService.SETTLE_WATERMARK_RESERVE_RECORDS),
                        (long) WalService.DEFAULT_SETTLE_WATERMARK);
                assertThat(settleWatermark.capacity()).isEqualTo(-1);
            } finally {
                service.close();
            }
            List<String> afterClose = QueueMetricsRegistry.snapshot().stream()
                    .map(QueueSnapshot::name)
                    .toList();
            assertThat(afterClose).doesNotContain(
                    "wal-order-queue-records",
                    "wal-order-slot-0-writer-pending-records",
                    "wal-order-slot-0-ring",
                    "wal-account-slot-0-writer-pending-records",
                    "wal-account-slot-0-ring",
                    "wal-freeze-ack-watermark-records",
                    "wal-freeze-watermark-records",
                    "wal-settle-watermark-records",
                    "wal-consumed-progress-queue");
        } finally {
            driver.close();
        }
    }

    @Test
    void drainsOrderSubmitByLaneAtOneThousandAndKeepsSharedSequenceOrder() throws Exception {
        Path aeronDir = tempDir.resolve("aeron-batch");
        Files.createDirectories(aeronDir);
        MediaDriver driver = MediaDriver.launch(new MediaDriver.Context()
                .aeronDirectoryName(aeronDir.toAbsolutePath().toString())
                .dirDeleteOnStart(true)
                .dirDeleteOnShutdown(true)
                .warnIfDirectoryExists(false));
        SlotStreamTopology topology = SlotStreamTopology.defaults();
        Path walRoot = tempDir.resolve("wal-batch");
        try (Aeron aeron = AeronSupport.connect(aeronDir)) {
            Subscription insertSubscription = aeron.addSubscription(
                    CHANNEL, topology.orderInsertStream(1));
            Subscription updateSubscription = aeron.addSubscription(
                    CHANNEL, topology.orderUpdateStream(1));
            List<OrderSlotBatchCodec.Batch> insertReceived = new ArrayList<>();
            List<OrderSlotBatchCodec.Batch> updateReceived = new ArrayList<>();
            FragmentAssembler insertAssembler = new FragmentAssembler(
                    (buffer, offset, length, header) -> insertReceived.add(
                            OrderSlotBatchCodec.decode(bytes(buffer, offset, length))));
            FragmentAssembler updateAssembler = new FragmentAssembler(
                    (buffer, offset, length, header) -> updateReceived.add(
                            OrderSlotBatchCodec.decode(bytes(buffer, offset, length))));
            WalService service = WalService.start(
                    aeron, CHANNEL, topology, walRoot,
                    WalService.DEFAULT_MESSAGES_PER_FILE,
                    WalService.DEFAULT_COMMIT_INTERVAL_MILLIS,
                    WalService.DEFAULT_RING_CAPACITY,
                    WalService.DEFAULT_BATCH_RECORDS,
                    WalService.DEFAULT_BATCH_MAX_WAIT_MILLIS,
                    WalService.DEFAULT_ORDER_BATCH_MAX_WAIT_MILLIS);
            Publication submitWal = aeron.addPublication(
                    CHANNEL, topology.orderSubmitWalStream());
            Publication freezeAckWal = aeron.addPublication(
                    CHANNEL, topology.orderFreezeAckWalStream());
            try {
                // 1400 freezeAck + 1000 newOrder + 600 cancelOrder：
                // update 列表承载 freezeAck/cancelOrder（自适应等待下可能拆成多个批次），
                // insert 列表承载 newOrder；若 ack/cancel 被拆到互不累加的列表或丢失，
                // 记录总数与顺序校验会失败。
                for (int i = 0; i < 1_400; i++) {
                    long orderId = i + 1L;
                    offer(freezeAckWal, OrderIngressCodec.encodeFreezeAck(
                            orderId, orderId, 101L, 1, (byte) 0, 1));
                }
                // 先等全部 freezeAck 被消费，避免并发发布时 submit 消息抢到 update 列表，
                // 改变“第一批纯 freezeAck、第二批 400 freezeAck + 600 cancel”的批次边界。
                awaitCondition("1400 freeze-ack records consumed",
                        () -> service.orderConsumerStatsJson()
                                .contains("\"recordsFreezeAck\":1400"));
                for (int i = 0; i < 1_000; i++) {
                    long orderId = i + 1L;
                    offer(submitWal, OrderIngressCodec.encodeNewOrder(
                            orderId, request(orderId, 101L, 1, Side.BUY)));
                }
                for (int i = 0; i < 600; i++) {
                    long orderId = i + 1L;
                    offer(submitWal, OrderIngressCodec.encodeCancel(
                            orderId, orderId, 101L, 1));
                }

                int totalRecords = 3_000;
                long deadline = System.nanoTime() + 10_000_000_000L;
                while (orderRecordCount(insertReceived) + orderRecordCount(updateReceived)
                        < totalRecords) {
                    insertSubscription.poll(insertAssembler, 256);
                    updateSubscription.poll(updateAssembler, 256);
                    if (System.nanoTime() > deadline) {
                        throw new IllegalStateException(
                                "timeout waiting for lane batches: insert="
                                        + orderRecordCount(insertReceived)
                                        + " update=" + orderRecordCount(updateReceived));
                    }
                    LockSupport.parkNanos(200_000L);
                }

                assertThat(orderRecordCount(insertReceived)).isEqualTo(1_000);
                assertThat(orderRecordCount(updateReceived)).isEqualTo(2_000);
                insertReceived.sort(java.util.Comparator.comparingLong(
                        OrderSlotBatchCodec.Batch::sequence));
                updateReceived.sort(java.util.Comparator.comparingLong(
                        OrderSlotBatchCodec.Batch::sequence));
                List<OrderSlotBatchCodec.Record> insertRecords =
                        orderRecords(insertReceived);
                List<OrderSlotBatchCodec.Record> updateRecords =
                        orderRecords(updateReceived);
                assertThat(insertRecords).allSatisfy(record ->
                        assertThat(OrderIngressCodec.decode(record.payload()))
                                .isInstanceOf(OrderIngressCodec.NewOrder.class));
                // update 批次按共享序列号排序后：前 1400 条 freezeAck，后 600 条 cancelOrder。
                assertThat(updateRecords.subList(0, 1_400)).allSatisfy(record ->
                        assertThat(OrderIngressCodec.decode(record.payload()))
                                .isInstanceOf(OrderIngressCodec.FreezeAck.class));
                assertThat(updateRecords.subList(1_400, 2_000)).allSatisfy(record ->
                        assertThat(OrderIngressCodec.decode(record.payload()))
                                .isInstanceOf(OrderIngressCodec.Cancel.class));

                // 共享序列号按批次递增分配：所有批次序列号唯一且连续，批次记录总数与消息数一致。
                List<OrderSlotBatchCodec.Batch> allBatches = new ArrayList<>();
                allBatches.addAll(insertReceived);
                allBatches.addAll(updateReceived);
                allBatches.sort(java.util.Comparator.comparingLong(
                        OrderSlotBatchCodec.Batch::sequence));
                assertThat(allBatches).isNotEmpty();
                for (int i = 0; i < allBatches.size(); i++) {
                    OrderSlotBatchCodec.Batch batch = allBatches.get(i);
                    assertThat(batch.sequence()).isEqualTo(i + 1L);
                    assertThat(batch.slot()).isEqualTo(1);
                    assertThat(batch.recordCount())
                            .isBetween(1, OrderSlotBatchCodec.MAX_RECORDS);
                }
                assertThat(allBatches.get(0).lane()).isEqualTo(OrderSlotBatchCodec.Lane.UPDATE);
                assertThat(service.orderSequence(1)).isEqualTo(allBatches.size());
                assertThat(service.orderConsumed()).isEqualTo(totalRecords);
                assertThat(service.orderDistributed()).isEqualTo(totalRecords);
                awaitWalsFlushed(service, totalRecords, 0L);

                WalReadResult slot1Wal = new MessageWalReader(
                        walRoot, MessageWalKind.ORDER, 1).readAll();
                assertThat(slot1Wal.records()).hasSize(totalRecords);
                List<OrderSlotBatchCodec.Record> deliveredRecords = new ArrayList<>();
                List<Long> expectedRecordSequences = new ArrayList<>();
                for (OrderSlotBatchCodec.Batch batch : allBatches) {
                    for (OrderSlotBatchCodec.Record record : batch.records()) {
                        deliveredRecords.add(record);
                        expectedRecordSequences.add(batch.sequence());
                    }
                }
                assertThat(slot1Wal.records()).extracting(WalRecord::sequence)
                        .containsExactlyElementsOf(expectedRecordSequences);
                for (int i = 0; i < totalRecords; i++) {
                    assertThat(slot1Wal.records().get(i).payload())
                            .isEqualTo(deliveredRecords.get(i).payload());
                }
                // WAL 文件由批次帧组成：批次元信息保留 sequence/recordCount/
                // typeSource/slotSource，按批次序列号与顺序一一对应下发批次。
                assertThat(slot1Wal.batches()).hasSize(allBatches.size());
                List<WalBatchRecord> storedBatches = new ArrayList<>(slot1Wal.batches());
                storedBatches.sort(java.util.Comparator.comparingLong(
                        WalBatchRecord::sequence));
                assertThat(storedBatches).extracting(WalBatchRecord::sequence)
                        .containsExactlyElementsOf(allBatches.stream()
                                .map(OrderSlotBatchCodec.Batch::sequence).toList());
                assertThat(storedBatches).extracting(WalBatchRecord::recordCount)
                        .containsExactlyElementsOf(allBatches.stream()
                                .map(OrderSlotBatchCodec.Batch::recordCount).toList());
                assertThat(storedBatches).extracting(WalBatchRecord::typeSource)
                        .containsExactlyElementsOf(allBatches.stream()
                                .map(batch -> batch.lane()
                                        == OrderSlotBatchCodec.Lane.INSERT
                                        ? WalBatchRecord.TypeSource.ORDER_INSERT
                                        : WalBatchRecord.TypeSource.ORDER_UPDATE)
                                .toList());
                assertThat(storedBatches).allSatisfy(batch ->
                        assertThat(batch.slotSource()).isEqualTo(1));
            } finally {
                submitWal.close();
                freezeAckWal.close();
                service.close();
                insertSubscription.close();
                updateSubscription.close();
            }
        } finally {
            driver.close();
        }
    }

    @Test
    void routesNewOrdersAndCancelsToDifferentOrderQueuesAndFlushesTimedTail() throws Exception {
        Path aeronDir = tempDir.resolve("aeron-order-typed");
        Files.createDirectories(aeronDir);
        MediaDriver driver = MediaDriver.launch(new MediaDriver.Context()
                .aeronDirectoryName(aeronDir.toAbsolutePath().toString())
                .dirDeleteOnStart(true)
                .dirDeleteOnShutdown(true)
                .warnIfDirectoryExists(false));
        SlotStreamTopology topology = SlotStreamTopology.defaults();
        Path walRoot = tempDir.resolve("wal-order-typed");
        try (Aeron aeron = AeronSupport.connect(aeronDir)) {
            @SuppressWarnings("unchecked")
            List<OrderSlotBatchCodec.Batch>[] insertReceived = new List[SLOTS];
            @SuppressWarnings("unchecked")
            List<OrderSlotBatchCodec.Batch>[] updateReceived = new List[SLOTS];
            @SuppressWarnings("unchecked")
            Subscription[] insertSubscriptions = new Subscription[SLOTS];
            @SuppressWarnings("unchecked")
            Subscription[] updateSubscriptions = new Subscription[SLOTS];
            List<FragmentAssembler> assemblers = new ArrayList<>();
            for (int slot = 0; slot < SLOTS; slot++) {
                insertReceived[slot] = new ArrayList<>();
                updateReceived[slot] = new ArrayList<>();
                insertSubscriptions[slot] = aeron.addSubscription(
                        CHANNEL, topology.orderInsertStream(slot));
                updateSubscriptions[slot] = aeron.addSubscription(
                        CHANNEL, topology.orderUpdateStream(slot));
                final int targetSlot = slot;
                assemblers.add(new FragmentAssembler(
                        (buffer, offset, length, header) -> {
                            OrderSlotBatchCodec.Batch batch = OrderSlotBatchCodec.decode(
                                    bytes(buffer, offset, length));
                            assertThat(batch.lane()).isEqualTo(OrderSlotBatchCodec.Lane.INSERT);
                            insertReceived[targetSlot].add(batch);
                        }));
                assemblers.add(new FragmentAssembler(
                        (buffer, offset, length, header) -> {
                            OrderSlotBatchCodec.Batch batch = OrderSlotBatchCodec.decode(
                                    bytes(buffer, offset, length));
                            assertThat(batch.lane()).isEqualTo(OrderSlotBatchCodec.Lane.UPDATE);
                            updateReceived[targetSlot].add(batch);
                        }));
            }
            // 低流量下通过 orderBatchMaxWait 小阈值兜底投送不足 1000 条的尾批。
            WalService service = WalService.start(
                    aeron, CHANNEL, topology, walRoot,
                    WalService.DEFAULT_MESSAGES_PER_FILE,
                    WalService.DEFAULT_COMMIT_INTERVAL_MILLIS,
                    WalService.DEFAULT_RING_CAPACITY,
                    WalService.DEFAULT_BATCH_RECORDS, 1L, 1L);
            Publication submitWal = aeron.addPublication(
                    CHANNEL, topology.orderSubmitWalStream());
            Publication freezeAckWal = aeron.addPublication(
                    CHANNEL, topology.orderFreezeAckWalStream());
            try {
                // slot1: 2 个 newOrder；slot0: 1 个 newOrder（symbolId=2 mod 2 = 0）。
                offer(submitWal, OrderIngressCodec.encodeNewOrder(
                        1L, request(11L, 101L, 1, Side.SELL)));
                offer(submitWal, OrderIngressCodec.encodeNewOrder(
                        2L, request(21L, 202L, 2, Side.BUY)));
                offer(submitWal, OrderIngressCodec.encodeNewOrder(
                        3L, request(12L, 101L, 1, Side.BUY)));
                // slot1: 1 个 cancelOrder；slot0: 无 cancelOrder。
                offer(submitWal, OrderIngressCodec.encodeCancel(4L, 11L, 101L, 1));
                // slot1 / slot0 各一条 freezeAck，均只能进入 update 队列。
                offer(freezeAckWal, OrderIngressCodec.encodeFreezeAck(
                        11L, 11L, 101L, 1, (byte) 0, 1));
                offer(freezeAckWal, OrderIngressCodec.encodeFreezeAck(
                        21L, 21L, 202L, 2, (byte) 0, 2));

                long deadline = System.nanoTime() + 5_000_000_000L;
                while (orderRecordCount(insertReceived[1])
                                + orderRecordCount(updateReceived[1]) < 4
                        || orderRecordCount(insertReceived[0])
                                + orderRecordCount(updateReceived[0]) < 2) {
                    pollOrderQueues(insertSubscriptions, updateSubscriptions, assemblers);
                    if (System.nanoTime() > deadline) {
                        throw new IllegalStateException(
                                "timeout waiting for typed order lane batches:"
                                        + " slot1 insert="
                                        + orderRecordCount(insertReceived[1])
                                        + ", update=" + orderRecordCount(updateReceived[1])
                                        + ", slot0 insert="
                                        + orderRecordCount(insertReceived[0])
                                        + ", update=" + orderRecordCount(updateReceived[0]));
                    }
                    LockSupport.parkNanos(200_000L);
                }

                assertThat(insertReceived[1]).allSatisfy(batch -> {
                    assertThat(batch.slot()).isEqualTo(1);
                    assertThat(batch.lane()).isEqualTo(OrderSlotBatchCodec.Lane.INSERT);
                    assertThat(batch.records()).allSatisfy(record ->
                            assertThat(OrderIngressCodec.decode(record.payload()))
                                    .isInstanceOf(OrderIngressCodec.NewOrder.class));
                });
                assertThat(updateReceived[1]).allSatisfy(batch -> {
                    assertThat(batch.slot()).isEqualTo(1);
                    assertThat(batch.lane()).isEqualTo(OrderSlotBatchCodec.Lane.UPDATE);
                    assertThat(batch.records()).allSatisfy(record -> {
                        OrderIngressCodec.Message message =
                                OrderIngressCodec.decode(record.payload());
                        assertThat(message).isInstanceOfAny(
                                OrderIngressCodec.FreezeAck.class,
                                OrderIngressCodec.Cancel.class);
                    });
                });
                assertThat(insertReceived[0]).allSatisfy(batch ->
                        assertThat(batch.records()).allSatisfy(record ->
                                assertThat(OrderIngressCodec.decode(record.payload()))
                                        .isInstanceOf(OrderIngressCodec.NewOrder.class)));
                assertThat(updateReceived[0]).allSatisfy(batch ->
                        assertThat(batch.records()).allSatisfy(record ->
                                assertThat(OrderIngressCodec.decode(record.payload()))
                                        .isInstanceOf(OrderIngressCodec.FreezeAck.class)));

                // 序列号按批次记录分配:一条尾批消息也独占一个批次号;总批次数由实际投递批次决定
                // (1ms/1ms 定时尾批可能合并也可能拆分),但同一 Slot 的 insert/update 必须共享连续序列。
                List<Long> slot1Sequences = new ArrayList<>();
                slot1Sequences.addAll(orderSequences(insertReceived[1]));
                slot1Sequences.addAll(orderSequences(updateReceived[1]));
                slot1Sequences.sort(Long::compareTo);
                assertThat(slot1Sequences).containsExactlyElementsOf(
                        java.util.stream.LongStream.rangeClosed(1L, slot1Sequences.size())
                                .boxed().toList());
                List<Long> slot0Sequences = new ArrayList<>();
                slot0Sequences.addAll(orderSequences(insertReceived[0]));
                slot0Sequences.addAll(orderSequences(updateReceived[0]));
                slot0Sequences.sort(Long::compareTo);
                assertThat(slot0Sequences).containsExactlyElementsOf(
                        java.util.stream.LongStream.rangeClosed(1L, slot0Sequences.size())
                                .boxed().toList());
                assertThat(service.orderSequence(1)).isEqualTo(slot1Sequences.size());
                assertThat(service.orderSequence(0)).isEqualTo(slot0Sequences.size());

                awaitWalsFlushed(service, 6L, 0L);
                assertWalMatchesDeliveredRecords(
                        walRoot, 1, insertReceived[1], updateReceived[1]);
                assertWalMatchesDeliveredRecords(
                        walRoot, 0, insertReceived[0], updateReceived[0]);
            } finally {
                submitWal.close();
                freezeAckWal.close();
                service.close();
                for (Subscription subscription : insertSubscriptions) {
                    subscription.close();
                }
                for (Subscription subscription : updateSubscriptions) {
                    subscription.close();
                }
            }
        } finally {
            driver.close();
        }
    }

    @Test
    void acceptsAccountCommandBatchAndDispatchesIndividualCommandsUnchanged() throws Exception {
        Path aeronDir = tempDir.resolve("aeron-account-batch");
        Files.createDirectories(aeronDir);
        MediaDriver driver = MediaDriver.launch(new MediaDriver.Context()
                .aeronDirectoryName(aeronDir.toAbsolutePath().toString())
                .dirDeleteOnStart(true)
                .dirDeleteOnShutdown(true)
                .warnIfDirectoryExists(false));
        SlotStreamTopology topology = SlotStreamTopology.defaults();
        Path walRoot = tempDir.resolve("wal-account-batch");
        try (Aeron aeron = AeronSupport.connect(aeronDir)) {
            Subscription[] accountSubscriptions = new Subscription[SLOTS];
            for (int slot = 0; slot < SLOTS; slot++) {
                accountSubscriptions[slot] = aeron.addSubscription(
                        CHANNEL, topology.accountRequestStream(slot));
            }
            List<SlotWalEnvelope.Envelope>[] received = new List[SLOTS];
            for (int slot = 0; slot < SLOTS; slot++) {
                received[slot] = new ArrayList<>();
            }
            FragmentHandler handler = (buffer, offset, length, header) -> {
                if (length > 0) {
                    SlotWalEnvelope.Envelope envelope =
                            SlotWalEnvelope.decode(bytes(buffer, offset, length));
                    received[envelope.slot()].add(envelope);
                }
            };
            FragmentAssembler assembler = new FragmentAssembler(handler);
            WalService service = WalService.start(
                    aeron, CHANNEL, topology, walRoot,
                    WalService.DEFAULT_MESSAGES_PER_FILE,
                    WalService.DEFAULT_COMMIT_INTERVAL_MILLIS,
                    WalService.DEFAULT_RING_CAPACITY,
                    WalService.DEFAULT_BATCH_RECORDS,
                    1L);
            Publication freezeWal = aeron.addPublication(
                    CHANNEL, topology.accountFreezeWalStream());
            Publication settleWal = aeron.addPublication(
                    CHANNEL, topology.accountSettleWalStream());
            try {
                // 同一批次包含两个 Slot 的 Freeze，以及同 Slot 的 Release；顺序必须保持。
                byte[] freezeSlot1 = AccountCommandCodec.encodeFreeze(
                        101L, 11L, 11L, 1, 0, 100L);
                byte[] freezeSlot0 = AccountCommandCodec.encodeFreeze(
                        202L, 12L, 12L, 1, 0, 200L);
                byte[] releaseSlot1 = AccountCommandCodec.encodeRelease(
                        101L, 11L, 0, 30L);
                offer(freezeWal, AccountCommandBatchCodec.encode(
                        List.of(freezeSlot1, freezeSlot0, releaseSlot1)));

                // Settle 队列也按批次接收；同一个 Account Slot 应得到连续序列号。
                byte[] settleSlot0 = AccountCommandCodec.encodeSettleFill(
                        202L, 21L, 12L, 0, 200L, 1, 20L);
                byte[] depositSlot1 = AccountCommandCodec.encodeDeposit(
                        31L, 101L, 1, 1_000L);
                offer(settleWal, AccountCommandBatchCodec.encode(
                        List.of(settleSlot0, depositSlot1)));

                awaitSize(accountSubscriptions, assembler, received, 1, 3);
                awaitSize(accountSubscriptions, assembler, received, 0, 2);

                // 序列号按 Account 批次记录分配（一个信封一个号），批内记录不再逐条编号。
                assertEnvelopeSequencesContiguous(received[1]);
                assertEnvelopeSequencesContiguous(received[0]);
                // Freeze 与 Settle 是两条入口队列，跨队列的先后不在这里假设；
                // 同一 Freeze 批次内部的 Freeze → Release 顺序必须保留。
                List<AccountCommandCodec.Command> slot1Commands = new ArrayList<>();
                int freezeIndex = -1;
                int releaseIndex = -1;
                for (int i = 0; i < records(received[1]).size(); i++) {
                    AccountCommandCodec.Command command =
                            AccountCommandCodec.decode(records(received[1]).get(i).payload());
                    slot1Commands.add(command);
                    if (command instanceof AccountCommandCodec.Freeze) {
                        freezeIndex = i;
                    } else if (command instanceof AccountCommandCodec.Release) {
                        releaseIndex = i;
                    }
                }
                assertThat(slot1Commands).containsExactlyInAnyOrder(
                        new AccountCommandCodec.Freeze(101L, 11L, 11L, 1, 0, 100L),
                        new AccountCommandCodec.Release(101L, 11L, 0, 30L),
                        new AccountCommandCodec.Deposit(31L, 101L, 1, 1_000L));
                assertThat(freezeIndex).isLessThan(releaseIndex);
                assertThat(records(received[0]))
                        .extracting(record -> AccountCommandCodec.decode(record.payload()))
                        .containsExactlyInAnyOrder(
                                new AccountCommandCodec.Freeze(202L, 12L, 12L, 1, 0, 200L),
                                new AccountCommandCodec.SettleFill(
                                        202L, 21L, 12L, 0, 200L, 1, 20L));

                // 下发仍是逐条 Account 命令，不是把输入批次原样转发给 Account Slot。
                for (SlotWalEnvelope.Envelope envelope : received[1]) {
                    for (SlotWalEnvelope.Record record : envelope.records()) {
                        assertThat(AccountCommandBatchCodec.isBatch(record.payload())).isFalse();
                    }
                }
                assertThat(service.accountConsumed()).isEqualTo(5L);
                assertThat(service.accountDistributed()).isEqualTo(5L);

                awaitWalsFlushed(service, 0L, 5L);
                WalReadResult accountSlot1 = new MessageWalReader(
                        walRoot, MessageWalKind.ACCOUNT, 1).readAll();
                List<SlotWalEnvelope.Envelope> slot1Envelopes =
                        new ArrayList<>(received[1]);
                slot1Envelopes.sort(java.util.Comparator.comparingLong(
                        SlotWalEnvelope.Envelope::sequence));
                List<Long> expectedSequences = new ArrayList<>();
                List<byte[]> expectedPayloads = new ArrayList<>();
                for (SlotWalEnvelope.Envelope envelope : slot1Envelopes) {
                    for (SlotWalEnvelope.Record record : envelope.records()) {
                        expectedSequences.add(envelope.sequence());
                        expectedPayloads.add(record.payload());
                    }
                }
                assertThat(accountSlot1.records()).extracting(WalRecord::sequence)
                        .containsExactlyElementsOf(expectedSequences);
                assertThat(accountSlot1.records()).extracting(WalRecord::payload)
                        .containsExactlyElementsOf(expectedPayloads);
                assertThat(accountSlot1.batches()).hasSize(slot1Envelopes.size());
                for (int i = 0; i < slot1Envelopes.size(); i++) {
                    WalBatchRecord walBatch = accountSlot1.batches().get(i);
                    SlotWalEnvelope.Envelope envelope = slot1Envelopes.get(i);
                    assertThat(walBatch.sequence()).isEqualTo(envelope.sequence());
                    assertThat(walBatch.recordCount()).isEqualTo(envelope.recordCount());
                    assertThat(walBatch.typeSource())
                            .isEqualTo(WalBatchRecord.TypeSource.ACCOUNT);
                    assertThat(walBatch.slotSource()).isEqualTo(1);
                    for (int r = 0; r < envelope.recordCount(); r++) {
                        assertThat(walBatch.records().get(r))
                                .isEqualTo(envelope.records().get(r).payload());
                    }
                }
                assertThat(accountSlot1.batches().stream()
                        .mapToInt(WalBatchRecord::recordCount).sum()).isEqualTo(3);
                assertThat(accountSlot1.batches()).allSatisfy(batch -> {
                    assertThat(batch.slotSource()).isEqualTo(1);
                    assertThat(batch.typeSource())
                            .isEqualTo(WalBatchRecord.TypeSource.ACCOUNT);
                });
            } finally {
                freezeWal.close();
                settleWal.close();
                service.close();
                for (Subscription subscription : accountSubscriptions) {
                    subscription.close();
                }
            }
            // 两个入口批次都各自扇出到 Account Slot 0/1。每条发生 ACCOUNT 进度变化的
            // 全局 commit 必须同时推进两个 Slot，不能出现“Slot0 先提交、Slot1 后提交”。
            // tracker 按时间窗/事件数合并提交，中间进度可能被合并跳过，但任何一条写出的
            // 快照都必须保持两个 Slot 同步推进，最终到 2/2。
            long slot0 = 0L;
            long slot1 = 0L;
            boolean sawProgress = false;
            for (var record : WalConsumedCommitLog.scan(walRoot).records()) {
                long next0 = accountSequence(record, 0);
                long next1 = accountSequence(record, 1);
                if (next0 == slot0 && next1 == slot1) {
                    continue;
                }
                assertThat(next0).isEqualTo(next1);
                assertThat(next0).isGreaterThan(slot0);
                slot0 = next0;
                slot1 = next1;
                sawProgress = true;
            }
            assertThat(sawProgress).isTrue();
            assertThat(slot0).isEqualTo(2L);
            assertThat(slot1).isEqualTo(2L);
        } finally {
            driver.close();
        }
    }

    @Test
    void reassemblesFragmentedAccountCommandBatchBeforeDecoding() throws Exception {
        Path aeronDir = tempDir.resolve("aeron-account-batch-fragments");
        Files.createDirectories(aeronDir);
        MediaDriver driver = MediaDriver.launch(new MediaDriver.Context()
                .aeronDirectoryName(aeronDir.toAbsolutePath().toString())
                .dirDeleteOnStart(true)
                .dirDeleteOnShutdown(true)
                .warnIfDirectoryExists(false));
        SlotStreamTopology topology = SlotStreamTopology.defaults();
        Path walRoot = tempDir.resolve("wal-account-batch-fragments");
        try (Aeron aeron = AeronSupport.connect(aeronDir)) {
            Subscription slotSubscription = aeron.addSubscription(
                    CHANNEL, topology.accountRequestStream(1));
            List<SlotWalEnvelope.Envelope> received = new ArrayList<>();
            FragmentAssembler assembler = new FragmentAssembler(
                    (buffer, offset, length, header) -> received.add(
                            SlotWalEnvelope.decode(bytes(buffer, offset, length))));
            WalService service = WalService.start(
                    aeron, CHANNEL, topology, walRoot,
                    WalService.DEFAULT_MESSAGES_PER_FILE,
                    WalService.DEFAULT_COMMIT_INTERVAL_MILLIS,
                    WalService.DEFAULT_RING_CAPACITY,
                    WalService.DEFAULT_BATCH_RECORDS,
                    1L);
            Publication freezeWal = aeron.addPublication(
                    CHANNEL, topology.accountFreezeWalStream());
            try {
                List<byte[]> commands = new ArrayList<>(WalService.DEFAULT_BATCH_RECORDS);
                for (int i = 0; i < WalService.DEFAULT_BATCH_RECORDS; i++) {
                    commands.add(AccountCommandCodec.encodeFreeze(
                            101L, 10_000L + i, 20_000L + i, 1, 0, 100L + i));
                }
                byte[] encodedBatch = AccountCommandBatchCodec.encode(commands);
                // 1000 条命令的批次远大于 Aeron 单帧 payload，WAL 必须先在入口重组 fragment。
                assertThat(encodedBatch.length).isGreaterThan(8_192);
                offer(freezeWal, encodedBatch);

                long deadline = System.nanoTime() + 5_000_000_000L;
                while (recordCount(received) < WalService.DEFAULT_BATCH_RECORDS) {
                    slotSubscription.poll(assembler, 256);
                    if (System.nanoTime() > deadline) {
                        throw new IllegalStateException(
                                "timeout waiting for reassembled account batch: received="
                                        + recordCount(received));
                    }
                    LockSupport.parkNanos(200_000L);
                }

                List<SlotWalEnvelope.Record> records = records(received);
                assertThat(records).hasSize(WalService.DEFAULT_BATCH_RECORDS);
                // 1000 条命令组成的单个 Account 批次只分配一个批次序列号。
                assertThat(received).hasSize(1);
                assertThat(received.get(0).sequence()).isEqualTo(1L);
                for (int i = 0; i < records.size(); i++) {
                    assertThat(records.get(i).payload()).isEqualTo(commands.get(i));
                }
                assertThat(service.accountConsumed())
                        .isEqualTo(WalService.DEFAULT_BATCH_RECORDS);
                assertThat(service.accountDistributed())
                        .isEqualTo(WalService.DEFAULT_BATCH_RECORDS);
                awaitWalsFlushed(service, 0L, WalService.DEFAULT_BATCH_RECORDS);
            } finally {
                freezeWal.close();
                service.close();
                slotSubscription.close();
            }
        } finally {
            driver.close();
        }
    }

    @Test
    @SuppressWarnings("unchecked")
    void routesBySlotWritesWalFilesAndContinuesSequencesAfterRestart() throws Exception {
        Path aeronDir = tempDir.resolve("aeron");
        Files.createDirectories(aeronDir);
        MediaDriver driver = MediaDriver.launch(new MediaDriver.Context()
                .aeronDirectoryName(aeronDir.toAbsolutePath().toString())
                .dirDeleteOnStart(true)
                .dirDeleteOnShutdown(true)
                .warnIfDirectoryExists(false));
        SlotStreamTopology topology = SlotStreamTopology.defaults();
        Path walRoot = tempDir.resolve("wal");
        try (Aeron aeron = AeronSupport.connect(aeronDir)) {
            Subscription[] orderSubscriptions = new Subscription[SLOTS * 2];
            Subscription[] accountSubscriptions = new Subscription[SLOTS];
            for (int slot = 0; slot < SLOTS; slot++) {
                orderSubscriptions[slot * 2] = aeron.addSubscription(
                        CHANNEL, topology.orderInsertStream(slot));
                orderSubscriptions[slot * 2 + 1] = aeron.addSubscription(
                        CHANNEL, topology.orderUpdateStream(slot));
                accountSubscriptions[slot] = aeron.addSubscription(
                        CHANNEL, topology.accountRequestStream(slot));
            }
            List<OrderSlotBatchCodec.Batch>[] orderReceived = new List[SLOTS];
            List<SlotWalEnvelope.Envelope>[] accountReceived = new List[SLOTS];
            for (int slot = 0; slot < SLOTS; slot++) {
                orderReceived[slot] = new ArrayList<>();
                accountReceived[slot] = new ArrayList<>();
            }
            FragmentHandler orderHandler = (buffer, offset, length, header) -> {
                OrderSlotBatchCodec.Batch batch =
                        OrderSlotBatchCodec.decode(bytes(buffer, offset, length));
                orderReceived[batch.slot()].add(batch);
            };
            FragmentHandler accountHandler = (buffer, offset, length, header) -> {
                SlotWalEnvelope.Envelope envelope =
                        SlotWalEnvelope.decode(bytes(buffer, offset, length));
                accountReceived[envelope.slot()].add(envelope);
            };
            FragmentHandler orderPollHandler = new FragmentAssembler(orderHandler);
            FragmentHandler accountPollHandler = new FragmentAssembler(accountHandler);

            WalService service = WalService.start(aeron, CHANNEL, topology, walRoot);
            assertThat(slotWriterThreadNames()).containsExactlyInAnyOrder(
                    "wal-order-slot-0-writer", "wal-order-slot-1-writer",
                    "wal-account-slot-0-writer", "wal-account-slot-1-writer");
            Publication orderSubmitWal = aeron.addPublication(
                    CHANNEL, topology.orderSubmitWalStream());
            Publication orderFreezeAckWal = aeron.addPublication(
                    CHANNEL, topology.orderFreezeAckWalStream());
            Publication accountFreezeWal = aeron.addPublication(
                    CHANNEL, topology.accountFreezeWalStream());
            Publication accountSettleWal = aeron.addPublication(
                    CHANNEL, topology.accountSettleWalStream());
            try {
                // Order Submit WAL：symbolId=1(pairId 1 -> slot 1) 两条、symbolId=2(slot 0) 一条
                offer(orderSubmitWal, OrderIngressCodec.encodeNewOrder(
                        1L, request(11L, 101L, 1, Side.SELL)));
                offer(orderSubmitWal, OrderIngressCodec.encodeNewOrder(
                        2L, request(21L, 202L, 2, Side.BUY)));
                offer(orderSubmitWal, OrderIngressCodec.encodeCancel(3L, 11L, 101L, 1));

                // Account Freeze WAL：userId=101(slot 1) 两条
                offer(accountFreezeWal, AccountCommandCodec.encodeFreeze(
                        101L, 11L, 11L, 1, 0, 1L));
                offer(accountFreezeWal, AccountCommandCodec.encodeFreeze(
                        101L, 12L, 12L, 1, 0, 1L));
                // Account Settle WAL：userId=202(slot 0) 充值一条
                offer(accountSettleWal, AccountCommandCodec.encodeDeposit(
                        31L, 202L, 1, 1_000L));

                awaitOrderSize(orderSubscriptions, orderPollHandler, orderReceived, 1, 2);
                awaitOrderSize(orderSubscriptions, orderPollHandler, orderReceived, 0, 1);
                awaitSize(accountSubscriptions, accountPollHandler, accountReceived, 1, 2);
                awaitSize(accountSubscriptions, accountPollHandler, accountReceived, 0, 1);

                // 每个队列独立批次序列号：slot(pairId)/slot(userId) 各自从 1 连续递增。
                assertThat(orderSequences(orderReceived[1])).containsExactlyElementsOf(
                        sequences1To(orderReceived[1].size()));
                assertThat(orderSequences(orderReceived[0])).containsExactlyElementsOf(
                        sequences1To(orderReceived[0].size()));
                assertEnvelopeSequencesContiguous(accountReceived[1]);
                assertEnvelopeSequencesContiguous(accountReceived[0]);

                // Order Freeze-Ack WAL：冻结回执回到 Order Slot 1
                offer(orderFreezeAckWal, OrderIngressCodec.encodeFreezeAck(
                        11L, 11L, 101L, 1, (byte) 0, 1));
                awaitOrderSize(orderSubscriptions, orderPollHandler, orderReceived, 1, 3);
                assertThat(orderSequences(orderReceived[1])).containsExactlyElementsOf(
                        sequences1To(orderReceived[1].size()));
                assertThat(OrderIngressCodec.decode(
                        orderRecords(orderReceived[1]).get(2).payload()))
                        .isInstanceOf(OrderIngressCodec.FreezeAck.class);
                assertThat(service.orderSequence(1)).isEqualTo(orderReceived[1].size());
                assertThat(service.orderSequence(0)).isEqualTo(orderReceived[0].size());
                assertThat(service.accountSequence(1)).isEqualTo(accountReceived[1].size());
                assertThat(service.accountSequence(0)).isEqualTo(accountReceived[0].size());

                // 原始业务消息被完整保留
                assertThat(OrderIngressCodec.decode(
                        orderRecords(orderReceived[1]).get(0).payload()))
                        .isInstanceOf(OrderIngressCodec.NewOrder.class);
                assertThat(OrderIngressCodec.decode(
                        orderRecords(orderReceived[1]).get(1).payload()))
                        .isInstanceOf(OrderIngressCodec.Cancel.class);
                assertThat(AccountCommandCodec.decode(
                        records(accountReceived[1]).get(0).payload()))
                        .isInstanceOf(AccountCommandCodec.Freeze.class);

                // 分发不再等待 Slot writer append/force，读取 WAL 文件前等待落盘批完成 force。
                awaitWalsFlushed(service, 4L, 3L);
                // WAL 文件命名与内容
                assertThat(walRoot.resolve(
                        "order/1/order-1-wal-1-1000.bin")).exists();
                assertThat(walRoot.resolve(
                        "order/0/order-0-wal-1-1000.bin")).exists();
                assertThat(walRoot.resolve(
                        "account/1/account-1-wal-1-1000.bin")).exists();
                assertThat(walRoot.resolve(
                        "account/0/account-0-wal-1-1000.bin")).exists();
                assertWalMatchesDeliveredRecords(
                        walRoot, 1, orderReceived[1], java.util.List.of());
                assertWalMatchesDeliveredAccountRecords(
                        walRoot, 1, accountReceived[1]);
            } finally {
                orderSubmitWal.close();
                orderFreezeAckWal.close();
                accountFreezeWal.close();
                accountSettleWal.close();
                service.close();
            }

            // 重启 WAL 服务：序列号从已有 WAL 文件续延，队列 slot 1 的下一条为 4
            WalService restarted = WalService.start(aeron, CHANNEL, topology, walRoot);
            Publication orderSubmitWal2 = null;
            try {
                int orderBatchesBeforeRestart = orderReceived[1].size();
                int accountBatchesBeforeRestart = accountReceived[1].size();
                assertThat(restarted.orderSequence(1)).isEqualTo(orderBatchesBeforeRestart);
                assertThat(restarted.accountSequence(1)).isEqualTo(accountBatchesBeforeRestart);
                orderSubmitWal2 = aeron.addPublication(
                        CHANNEL, topology.orderSubmitWalStream());
                offer(orderSubmitWal2, OrderIngressCodec.encodeNewOrder(
                        4L, request(31L, 101L, 1, Side.BUY)));
                awaitOrderSize(orderSubscriptions, orderPollHandler, orderReceived, 1, 4);
                awaitWalsFlushed(restarted, 1L, 0L);
                assertThat(orderSequences(orderReceived[1])).containsExactlyElementsOf(
                        sequences1To(orderReceived[1].size()));
                assertThat(restarted.orderSequence(1)).isEqualTo(orderReceived[1].size());
                assertWalMatchesDeliveredRecords(
                        walRoot, 1, orderReceived[1], java.util.List.of());
            } finally {
                if (orderSubmitWal2 != null) {
                    orderSubmitWal2.close();
                }
                restarted.close();
                for (Subscription subscription : orderSubscriptions) {
                    subscription.close();
                }
                for (Subscription subscription : accountSubscriptions) {
                    subscription.close();
                }
            }
        } finally {
            driver.close();
        }
    }

    @Test
    void tracksConsumedBatchProgressViaDisruptorAndRestoresItAfterRestart() throws Exception {
        Path aeronDir = tempDir.resolve("aeron-consumed-progress");
        Files.createDirectories(aeronDir);
        MediaDriver driver = MediaDriver.launch(new MediaDriver.Context()
                .aeronDirectoryName(aeronDir.toAbsolutePath().toString())
                .dirDeleteOnStart(true)
                .dirDeleteOnShutdown(true)
                .warnIfDirectoryExists(false));
        SlotStreamTopology topology = SlotStreamTopology.defaults();
        Path walRoot = tempDir.resolve("wal-consumed-progress");
        int slot = com.exchange.common.routing.SlotRouter.orderSlot(
                1, topology.orderSlotCount());
        try (Aeron aeron = AeronSupport.connect(aeronDir)) {
            Publication submitWal = null;
            Publication settleAckWal = null;
            WalService service = WalService.start(aeron, CHANNEL, topology, walRoot, 1);
            try {
                submitWal = aeron.addPublication(
                        CHANNEL, topology.orderSubmitWalStream());
                offer(submitWal, OrderIngressCodec.encodeNewOrder(
                        1L, request(1L, 101L, 1, Side.BUY)));
                awaitCondition("consumed order batch sequence", () ->
                        service.consumedSequence(
                                slot, WalBatchRecord.TypeSource.ORDER_INSERT) == 1L);
                awaitCondition("global consumed commit for order batch", () ->
                        service.consumedCommitSequence() >= 2L
                                && WalConsumedCommitLog.last(walRoot) != null);

                assertThat(WalConsumedCommitLog.path(walRoot)).exists();
                assertThat(WalConsumedFiles.files(walRoot)).isEmpty();
                var committed = WalConsumedCommitLog.last(walRoot);
                assertThat(committed.progress())
                        .contains(new WalConsumedProgress(
                                slot, WalBatchRecord.TypeSource.ORDER_INSERT, 1L))
                        .hasSize(topology.orderSlotCount() * 4
                                + topology.accountSlotCount());
                assertThat(service.consumedSequence(
                        slot, WalBatchRecord.TypeSource.ORDER_UPDATE)).isZero();
                assertThat(service.consumedTrackerErrorCount()).isZero();
                awaitWalsFlushed(service, 1L, 0L);

                // settle ack 控制流不写 WAL，但会追加全局 commit 记录。
                settleAckWal = aeron.addPublication(
                        CHANNEL, topology.orderSettleAckStream());
                offer(settleAckWal, SettleAckBatchRecordCodec.encode(List.of(
                        new SettleAckBatchRecordCodec.Entry(
                                slot, SettleAckBatchRecordCodec.MsgType.CANCEL, 7L),
                        new SettleAckBatchRecordCodec.Entry(
                                slot, SettleAckBatchRecordCodec.MsgType.FREEZE_ACK, 7L))));
                awaitCondition("settle ack consumed progress", () ->
                        service.consumedSequence(
                                slot, WalConsumedMsgType.ORDER_CANCEL) == 7L
                                && service.consumedSequence(
                                slot, WalConsumedMsgType.ORDER_FREEZE_ACK) == 7L);
                assertThat(service.settleAckMessages()).isEqualTo(1L);
                assertThat(service.settleAckEntries()).isEqualTo(2L);
                assertThat(service.settleAckErrorCount()).isZero();
                assertThat(WalConsumedCommitLog.last(walRoot).progress()).contains(
                        new WalConsumedProgress(
                                slot, WalConsumedMsgType.ORDER_CANCEL, 7L),
                        new WalConsumedProgress(
                                slot, WalConsumedMsgType.ORDER_FREEZE_ACK, 7L));
                assertThat(WalConsumedFiles.files(walRoot)).isEmpty();
                assertThat(service.consumedCommitCount()).isGreaterThanOrEqualTo(3L);
            } finally {
                if (submitWal != null) {
                    submitWal.close();
                }
                if (settleAckWal != null) {
                    settleAckWal.close();
                }
                service.close();
            }

            WalService restarted =
                    WalService.start(aeron, CHANNEL, topology, walRoot, 1);
            Publication restartedSubmit = null;
            try {
                assertThat(restarted.consumedSequence(
                        slot, WalBatchRecord.TypeSource.ORDER_INSERT)).isEqualTo(1L);
                assertThat(restarted.consumedSequence(
                        slot, WalBatchRecord.TypeSource.ORDER_UPDATE)).isZero();
                assertThat(restarted.consumedSequence(
                        slot, WalConsumedMsgType.ORDER_CANCEL)).isEqualTo(7L);
                assertThat(restarted.consumedSequence(
                        slot, WalConsumedMsgType.ORDER_FREEZE_ACK)).isEqualTo(7L);
                assertThat(restarted.consumedProgress()).contains(
                        new WalConsumedProgress(
                                slot, WalBatchRecord.TypeSource.ORDER_INSERT, 1L),
                        new WalConsumedProgress(
                                slot, WalConsumedMsgType.ORDER_CANCEL, 7L),
                        new WalConsumedProgress(
                                slot, WalConsumedMsgType.ORDER_FREEZE_ACK, 7L));
                // ack 可以领先于重启后新 batch 的 WAL 文件边界（例如崩溃丢尾），
                // 不能因此让同 Slot 后续 numbered 检查点校验失败。
                restartedSubmit = aeron.addPublication(
                        CHANNEL, topology.orderSubmitWalStream());
                offer(restartedSubmit, OrderIngressCodec.encodeNewOrder(
                        2L, request(2L, 101L, 1, Side.BUY)));
                awaitCondition("restarted consumed order batch", () ->
                        restarted.consumedSequence(
                                slot, WalBatchRecord.TypeSource.ORDER_INSERT) == 2L);
                assertThat(WalConsumedCommitLog.last(walRoot).progress()).contains(
                        new WalConsumedProgress(
                                slot, WalConsumedMsgType.ORDER_CANCEL, 7L),
                        new WalConsumedProgress(
                                slot, WalConsumedMsgType.ORDER_FREEZE_ACK, 7L));
                assertThat(WalConsumedFiles.files(walRoot)).isEmpty();
            } finally {
                if (restartedSubmit != null) {
                    restartedSubmit.close();
                }
                restarted.close();
            }
        } finally {
            driver.close();
        }
    }

    @Test
    void freezeAckWatermarkReservesAccountPollsAndFreezeAckBatchRecordRestores()
            throws Exception {
        Path aeronDir = tempDir.resolve("aeron-factor-watermark");
        Files.createDirectories(aeronDir);
        MediaDriver driver = MediaDriver.launch(new MediaDriver.Context()
                .aeronDirectoryName(aeronDir.toAbsolutePath().toString())
                .dirDeleteOnStart(true)
                .dirDeleteOnShutdown(true)
                .warnIfDirectoryExists(false));
        SlotStreamTopology topology = SlotStreamTopology.defaults();
        Path walRoot = tempDir.resolve("wal-factor-watermark");
        try (Aeron aeron = AeronSupport.connect(aeronDir)) {
            Subscription accountSlot1 = aeron.addSubscription(
                    CHANNEL, topology.accountRequestStream(1));
            Subscription orderUpdateSlot1 = aeron.addSubscription(
                    CHANNEL, topology.orderUpdateStream(1));
            List<SlotWalEnvelope.Envelope> accountReceived = new ArrayList<>();
            List<OrderSlotBatchCodec.Batch> orderReceived = new ArrayList<>();
            FragmentAssembler accountAssembler = new FragmentAssembler(
                    (buffer, offset, length, header) -> accountReceived.add(
                            SlotWalEnvelope.decode(bytes(buffer, offset, length))));
            FragmentAssembler orderAssembler = new FragmentAssembler(
                    (buffer, offset, length, header) -> orderReceived.add(
                            OrderSlotBatchCodec.decode(bytes(buffer, offset, length))));
            WalService service = WalService.start(
                    aeron, CHANNEL, topology, walRoot,
                    WalService.DEFAULT_MESSAGES_PER_FILE,
                    WalService.DEFAULT_COMMIT_INTERVAL_MILLIS,
                    WalService.DEFAULT_RING_CAPACITY,
                    WalService.DEFAULT_BATCH_RECORDS, 1L, 1L);
            Publication freezeWal = aeron.addPublication(
                    CHANNEL, topology.accountFreezeWalStream());
            Publication settleWal = aeron.addPublication(
                    CHANNEL, topology.accountSettleWalStream());
            Publication freezeAckWal = aeron.addPublication(
                    CHANNEL, topology.orderFreezeAckWalStream());
            try {
                awaitCondition("freeze-ack watermark default",
                        () -> service.freezeAckWatermark() == 25_000);

                // freeze 流（3100）只承载 FREEZE：3 条 FREEZE 按实际消费条数净扣 3 条。
                offer(freezeWal, AccountCommandBatchCodec.encode(List.of(
                        AccountCommandCodec.encodeFreeze(101L, 1L, 1L, 1, 0, 10L),
                        AccountCommandCodec.encodeFreeze(101L, 2L, 2L, 1, 0, 10L),
                        AccountCommandCodec.encodeFreeze(101L, 4L, 4L, 1, 0, 10L))));
                awaitCondition("account freeze batch consumed",
                        () -> service.accountConsumed() == 3L);
                awaitCondition("freeze-ack watermark charged for 3 freeze commands",
                        () -> service.freezeAckWatermark() == 24_997);

                // settle 流（3101）承载 Release 与 SettleFill 合批：2 条命令再净扣 2 条。
                offer(settleWal, AccountCommandBatchCodec.encodeSettleCommands(List.of(
                        new AccountCommandCodec.Release(101L, 3L, 0, 10L),
                        new AccountCommandCodec.SettleFill(
                                101L, 1L, 1L, 0, 10L, 1, 5L))));
                awaitCondition("settle batch consumed",
                        () -> service.accountConsumed() == 5L);
                awaitCondition("freeze-ack watermark charged for release and settle commands",
                        () -> service.freezeAckWatermark() == 24_995);

                // 消费 FREEZE_ACK 本身不再修改 freeze-ack 水位（原逐条 +1 已移除），
                // 只按原规则扣 settle 水位（占位 1000、消费 2 条、返还 998）。
                offer(freezeAckWal, OrderIngressCodec.encodeFreezeAck(
                        1L, 1L, 101L, 1, (byte) 0, 1));
                offer(freezeAckWal, OrderIngressCodec.encodeFreezeAck(
                        2L, 2L, 101L, 1, (byte) 0, 1));
                awaitCondition("freeze ack records consumed", () -> {
                    orderUpdateSlot1.poll(orderAssembler, 256);
                    return service.orderConsumed() == 2L
                            && orderRecordCount(orderReceived) >= 2;
                });
                awaitCondition("freeze-ack watermark unchanged by freeze ack messages",
                        () -> service.freezeAckWatermark() == 24_995);
                awaitCondition("settle watermark charged for two freeze ack messages",
                        () -> service.settleWatermark()
                                == WalService.DEFAULT_SETTLE_WATERMARK - 2);

                // freeze-ack 批次记录回补 4 条：不路由到 Order Slot，orderConsumed 不变。
                offer(freezeAckWal, FreezeAckBatchRecordCodec.encode(1, 100L, 4));
                awaitCondition("freeze-ack batch record restores watermark",
                        () -> service.freezeAckWatermark() == 24_999);
                assertThat(service.orderConsumed()).isEqualTo(2L);
                assertThat(orderRecordCount(orderReceived)).isEqualTo(2);
                awaitCondition("order consumer stats flushed freeze-ack batch record", () ->
                        service.orderConsumerStatsJson()
                                .contains("\"freezeAckBatchRecords\":1"));
                assertThat(service.orderConsumerStatsJson()).contains(
                        "\"freezeAckBatchRecords\":1",
                        "\"freezeAckBatchRestoredRecords\":4");

                // 旧格式的单条 FREEZE 命令同样按 1 条记录扣 freeze-ack 水位。
                offer(freezeWal, AccountCommandCodec.encodeFreeze(
                        101L, 5L, 5L, 1, 0, 10L));
                awaitCondition("single legacy freeze consumed",
                        () -> service.accountConsumed() == 6L);
                awaitCondition("freeze-ack watermark charged for legacy single command",
                        () -> service.freezeAckWatermark() == 24_998);

                // 3100/3101 上的 freeze/settle 批次记录属于控制消息：不消耗 freeze-ack 水位。
                offer(freezeWal, FreezeBatchRecordCodec.encode(1, 101L, 3));
                offer(settleWal, SettleBatchRecordCodec.encode(1, 102L, 2));
                awaitCondition("control batch records consumed", () -> {
                    String snapshot = service.accountConsumerStatsJson();
                    return snapshot.contains("\"freezeBatchRecords\":1")
                            && snapshot.contains("\"settleBatchRecords\":1");
                });
                awaitCondition("freeze-ack watermark unchanged by control records",
                        () -> service.freezeAckWatermark() == 24_998);
                assertThat(service.accountConsumed()).isEqualTo(6L);

                // 重启回放产出使用 consumedCount=0 的水位中性控制记录：控制记录仍被消费并
                // 计入统计，但三个水位都不增加。FARC=0 不能把 freeze-ack 加回，FBRC=0/
                // SBRC=0 不能把 freeze/settle 水位加回。
                int freezeBeforeNeutral = service.freezeWatermark();
                int settleBeforeNeutral = service.settleWatermark();
                int freezeAckBeforeNeutral = service.freezeAckWatermark();
                offer(freezeAckWal, FreezeAckBatchRecordCodec.encode(1, 103L, 0));
                awaitCondition("neutral freeze-ack batch record consumed", () ->
                        service.orderConsumerStatsJson()
                                .contains("\"freezeAckBatchRecords\":2"));
                assertThat(service.freezeAckWatermark()).isEqualTo(freezeAckBeforeNeutral);

                offer(freezeWal, FreezeBatchRecordCodec.encode(1, 104L, 0));
                offer(settleWal, SettleBatchRecordCodec.encode(1, 105L, 0));
                awaitCondition("neutral freeze/settle batch records consumed", () -> {
                    String snapshot = service.accountConsumerStatsJson();
                    return snapshot.contains("\"freezeBatchRecords\":2")
                            && snapshot.contains("\"settleBatchRecords\":2");
                });
                assertThat(service.freezeWatermark()).isEqualTo(freezeBeforeNeutral);
                assertThat(service.settleWatermark()).isEqualTo(settleBeforeNeutral);
                assertThat(service.freezeAckWatermark()).isEqualTo(freezeAckBeforeNeutral);
                assertThat(service.orderConsumerStatsJson())
                        .contains("\"freezeAckBatchRestoredRecords\":4");
                assertThat(service.accountConsumerStatsJson())
                        .contains("\"freezeBatchRestoredRecords\":3")
                        .contains("\"settleBatchRestoredRecords\":2");

                for (int i = 0; i < 16 && recordCount(accountReceived) < 6; i++) {
                    accountSlot1.poll(accountAssembler, 256);
                    LockSupport.parkNanos(200_000L);
                }
                assertThat(recordCount(accountReceived)).isEqualTo(6);
            } finally {
                freezeWal.close();
                settleWal.close();
                freezeAckWal.close();
                service.close();
                accountSlot1.close();
                orderUpdateSlot1.close();
            }
        } finally {
            driver.close();
        }
    }

    @Test
    void freezeAckWatermarkBelowReserveGatesOnlyFreezePollAndStillConsumesSettle()
            throws Exception {
        Path aeronDir = tempDir.resolve("aeron-watermark-gate");
        Files.createDirectories(aeronDir);
        MediaDriver driver = MediaDriver.launch(new MediaDriver.Context()
                .aeronDirectoryName(aeronDir.toAbsolutePath().toString())
                .dirDeleteOnStart(true)
                .dirDeleteOnShutdown(true)
                .warnIfDirectoryExists(false));
        SlotStreamTopology topology = SlotStreamTopology.defaults();
        Path walRoot = tempDir.resolve("wal-watermark-gate");
        try (Aeron aeron = AeronSupport.connect(aeronDir)) {
            Subscription accountSlot1 = aeron.addSubscription(
                    CHANNEL, topology.accountRequestStream(1));
            Subscription orderUpdateSlot1 = aeron.addSubscription(
                    CHANNEL, topology.orderUpdateStream(1));
            List<SlotWalEnvelope.Envelope> accountReceived = new ArrayList<>();
            List<OrderSlotBatchCodec.Batch> orderReceived = new ArrayList<>();
            FragmentAssembler accountAssembler = new FragmentAssembler(
                    (buffer, offset, length, header) -> accountReceived.add(
                            SlotWalEnvelope.decode(bytes(buffer, offset, length))));
            FragmentAssembler orderAssembler = new FragmentAssembler(
                    (buffer, offset, length, header) -> orderReceived.add(
                            OrderSlotBatchCodec.decode(bytes(buffer, offset, length))));
            // freeze-ack 水位初值 10_000：消费 1 条 Account 命令后剩 9_999 < 10_000，
            // account-settle-wal 不受门控继续消费，仅 account-freeze-wal 占位失败跳过。
            WalService service = WalService.start(
                    aeron, CHANNEL, topology, walRoot,
                    WalService.DEFAULT_MESSAGES_PER_FILE,
                    WalService.DEFAULT_COMMIT_INTERVAL_MILLIS,
                    WalService.DEFAULT_RING_CAPACITY,
                    WalService.DEFAULT_BATCH_RECORDS, 1L, 1L,
                    10_000,
                    WalService.DEFAULT_FREEZE_WATERMARK,
                    WalService.DEFAULT_SETTLE_WATERMARK,
                    WalService.DEFAULT_FORCE_BATCH_RECORDS);
            Publication freezeWal = aeron.addPublication(
                    CHANNEL, topology.accountFreezeWalStream());
            Publication settleWal = aeron.addPublication(
                    CHANNEL, topology.accountSettleWalStream());
            Publication freezeAckWal = aeron.addPublication(
                    CHANNEL, topology.orderFreezeAckWalStream());
            try {
                awaitCondition("freeze-ack watermark initial value",
                        () -> service.freezeAckWatermark() == 10_000);

                // ① 消费 1 条 settle 命令：account-settle-wal 不受门控，净扣 1，水位 9_999。
                offer(settleWal, AccountCommandCodec.encodeSettleFill(
                        101L, 21L, 12L, 0, 100L, 1, 20L));
                awaitCondition("first settle consumed",
                        () -> service.accountConsumed() == 1L);
                awaitCondition("freeze-ack watermark charged for settle command",
                        () -> service.freezeAckWatermark() == 9_999);

                // ② 水位 9_999 < 10_000：settle 入口不受门控，继续消费第 2 条 settle 命令
                //    并净扣至 9_998；freeze 入口占位失败跳过，FREEZE 命令留在原队列。
                offer(freezeWal, AccountCommandCodec.encodeFreeze(
                        101L, 11L, 11L, 1, 0, 100L));
                offer(settleWal, AccountCommandCodec.encodeSettleFill(
                        101L, 22L, 13L, 0, 100L, 1, 20L));
                awaitCondition("second settle consumed while below reserve",
                        () -> service.accountConsumed() == 2L);
                awaitCondition("freeze-ack watermark charged for second settle",
                        () -> service.freezeAckWatermark() == 9_998);
                long quietUntil = System.nanoTime() + 400_000_000L;
                while (System.nanoTime() < quietUntil) {
                    accountSlot1.poll(accountAssembler, 256);
                    LockSupport.parkNanos(1_000_000L);
                }
                assertThat(service.accountConsumed()).isEqualTo(2L);
                assertThat(service.freezeAckWatermark()).isEqualTo(9_998);

                // ③ 一条 freeze-ack 批次记录回补 1 条：水位回到 9_999 仍 < 10_000，
                //    freeze 入口继续跳过；记录不路由到 Order Slot。
                offer(freezeAckWal, FreezeAckBatchRecordCodec.encode(1, 1L, 1));
                awaitCondition("freeze-ack watermark restored to below reserve",
                        () -> service.freezeAckWatermark() == 9_999);
                assertThat(service.orderConsumed()).isZero();
                quietUntil = System.nanoTime() + 300_000_000L;
                while (System.nanoTime() < quietUntil) {
                    accountSlot1.poll(accountAssembler, 256);
                    LockSupport.parkNanos(1_000_000L);
                }
                assertThat(service.accountConsumed()).isEqualTo(2L);
                assertThat(service.freezeAckWatermark()).isEqualTo(9_999);

                // ④ 再回补 1 条：水位回 10_000，freeze 入口占位成功并消费待处理的 FREEZE
                //    命令，净扣 1 后再次剩 9_999。
                offer(freezeAckWal, FreezeAckBatchRecordCodec.encode(1, 2L, 1));
                awaitCondition("freeze command consumed after second restore",
                        () -> service.accountConsumed() == 3L);
                awaitCondition("freeze-ack watermark charged for freeze command",
                        () -> service.freezeAckWatermark() == 9_999);
                awaitCondition("order consumer stats flushed two batch records", () ->
                        service.orderConsumerStatsJson()
                                .contains("\"freezeAckBatchRecords\":2"));
                assertThat(service.orderConsumerStatsJson()).contains(
                        "\"freezeAckBatchRecords\":2",
                        "\"freezeAckBatchRestoredRecords\":2");
                assertThat(service.orderConsumed()).isZero();
                assertThat(orderRecordCount(orderReceived)).isZero();

                // 实际路由到 Account Slot 的 3 个真实命令批次（2 条 settle + 1 条 freeze），
                // 控制记录不会额外下发。
                for (int i = 0; i < 16 && recordCount(accountReceived) < 3; i++) {
                    accountSlot1.poll(accountAssembler, 256);
                    LockSupport.parkNanos(200_000L);
                }
                assertThat(recordCount(accountReceived)).isEqualTo(3);
            } finally {
                freezeWal.close();
                settleWal.close();
                freezeAckWal.close();
                service.close();
                accountSlot1.close();
                orderUpdateSlot1.close();
            }
        } finally {
            driver.close();
        }
    }

    @Test
    void freezeWatermarkReservesSubmitNewOrderAndFreezeBatchRecordRestores()
            throws Exception {
        Path aeronDir = tempDir.resolve("aeron-freeze-watermark");
        Files.createDirectories(aeronDir);
        MediaDriver driver = MediaDriver.launch(new MediaDriver.Context()
                .aeronDirectoryName(aeronDir.toAbsolutePath().toString())
                .dirDeleteOnStart(true)
                .dirDeleteOnShutdown(true)
                .warnIfDirectoryExists(false));
        SlotStreamTopology topology = SlotStreamTopology.defaults();
        Path walRoot = tempDir.resolve("wal-freeze-watermark");
        try (Aeron aeron = AeronSupport.connect(aeronDir)) {
            Subscription orderInsertSlot1 = aeron.addSubscription(
                    CHANNEL, topology.orderInsertStream(1));
            Subscription orderUpdateSlot1 = aeron.addSubscription(
                    CHANNEL, topology.orderUpdateStream(1));
            Subscription accountSlot1 = aeron.addSubscription(
                    CHANNEL, topology.accountRequestStream(1));
            List<OrderSlotBatchCodec.Batch> insertReceived = new ArrayList<>();
            List<OrderSlotBatchCodec.Batch> updateReceived = new ArrayList<>();
            List<SlotWalEnvelope.Envelope> accountReceived = new ArrayList<>();
            FragmentAssembler insertAssembler = new FragmentAssembler(
                    (buffer, offset, length, header) -> insertReceived.add(
                            OrderSlotBatchCodec.decode(bytes(buffer, offset, length))));
            FragmentAssembler updateAssembler = new FragmentAssembler(
                    (buffer, offset, length, header) -> updateReceived.add(
                            OrderSlotBatchCodec.decode(bytes(buffer, offset, length))));
            FragmentAssembler accountAssembler = new FragmentAssembler(
                    (buffer, offset, length, header) -> accountReceived.add(
                            SlotWalEnvelope.decode(bytes(buffer, offset, length))));
            // freeze 水位初值 10_000：消费 1 条 newOrder 后剩 9_999 < 10_000，下一轮 submit 占位失败。
            WalService service = WalService.start(
                    aeron, CHANNEL, topology, walRoot,
                    WalService.DEFAULT_MESSAGES_PER_FILE,
                    WalService.DEFAULT_COMMIT_INTERVAL_MILLIS,
                    WalService.DEFAULT_RING_CAPACITY,
                    WalService.DEFAULT_BATCH_RECORDS, 1L, 1L,
                    WalService.DEFAULT_FREEZE_ACK_WATERMARK,
                    10_000,
                    WalService.DEFAULT_SETTLE_WATERMARK,
                    WalService.DEFAULT_FORCE_BATCH_RECORDS);
            Publication submitWal = aeron.addPublication(
                    CHANNEL, topology.orderSubmitWalStream());
            Publication accountFreezeWal = aeron.addPublication(
                    CHANNEL, topology.accountFreezeWalStream());
            try {
                assertThat(service.freezeWatermark()).isEqualTo(10_000);
                assertThat(service.settleWatermark())
                        .isEqualTo(WalService.DEFAULT_SETTLE_WATERMARK);

                // ① 占位 freeze + settle 两个水位成功：消费 1 条 newOrder，freeze 净扣 1，
                //    settle 水位不变。
                offer(submitWal, OrderIngressCodec.encodeNewOrder(
                        1L, request(11L, 101L, 1, Side.BUY)));
                awaitCondition("first new order consumed", () -> {
                    orderInsertSlot1.poll(insertAssembler, 256);
                    orderUpdateSlot1.poll(updateAssembler, 256);
                    return service.orderConsumed() == 1L;
                });
                awaitCondition("freeze watermark charged for new order",
                        () -> service.freezeWatermark() == 9_999);
                awaitCondition("settle watermark unchanged for new order",
                        () -> service.settleWatermark()
                                == WalService.DEFAULT_SETTLE_WATERMARK);

                // ② freeze 水位 9_999 < 10_000：第二条 newOrder 与 cancel 都在 submit 占位失败，
                //    留在 order-submit-wal 不再被 poll（submit 必须同时占位两个水位）。
                offer(submitWal, OrderIngressCodec.encodeNewOrder(
                        2L, request(12L, 101L, 1, Side.BUY)));
                offer(submitWal, OrderIngressCodec.encodeCancel(3L, 13L, 101L, 1));
                long quietUntil = System.nanoTime() + 400_000_000L;
                while (System.nanoTime() < quietUntil) {
                    orderInsertSlot1.poll(insertAssembler, 256);
                    orderUpdateSlot1.poll(updateAssembler, 256);
                    accountSlot1.poll(accountAssembler, 256);
                    LockSupport.parkNanos(1_000_000L);
                }
                assertThat(service.orderConsumed()).isEqualTo(1L);
                assertThat(service.freezeWatermark()).isEqualTo(9_999);

                // ③ account-freeze-wal 的 FREEZE 命令消费不再给 freeze 水位 +1（改由批次记录回补）。
                offer(accountFreezeWal, AccountCommandCodec.encodeFreeze(
                        101L, 11L, 11L, 1, 0, 100L));
                awaitCondition("freeze record consumed",
                        () -> service.accountConsumed() == 1L);
                assertThat(service.freezeWatermark()).isEqualTo(9_999);
                awaitCondition("freeze-ack watermark charged for freeze command",
                        () -> service.freezeAckWatermark()
                                == WalService.DEFAULT_FREEZE_ACK_WATERMARK - 1);

                // ④ freeze 批次记录回补 1 条水位：不路由到 Account Slot；水位回到 10_000 后
                //    放行第二条 newOrder 与 cancel（newOrder 净扣 freeze，cancel 净扣 settle）。
                offer(accountFreezeWal, FreezeBatchRecordCodec.encode(1, 1L, 1));
                awaitCondition("submit messages consumed after freeze record restore", () -> {
                    orderInsertSlot1.poll(insertAssembler, 256);
                    orderUpdateSlot1.poll(updateAssembler, 256);
                    return service.orderConsumed() == 3L;
                });
                awaitCondition("freeze watermark charged for second new order",
                        () -> service.freezeWatermark() == 9_999);
                awaitCondition("settle watermark charged for cancel",
                        () -> service.settleWatermark()
                                == WalService.DEFAULT_SETTLE_WATERMARK - 1);
                assertThat(service.accountConsumed()).isEqualTo(1L);
                awaitCondition("account consumer stats flushed freeze batch record", () ->
                        service.accountConsumerStatsJson()
                                .contains("\"freezeBatchRecords\":1"));
                assertThat(service.accountConsumerStatsJson()).contains(
                        "\"freezeWatermark\":",
                        "\"freezeBatchRecords\":1",
                        "\"freezeBatchRestoredRecords\":1");
                // freeze 批次记录从未作为账户命令路由到 Account Slot（只收到 1 条 FREEZE 命令）。
                for (int i = 0; i < 8; i++) {
                    accountSlot1.poll(accountAssembler, 256);
                }
                assertThat(recordCount(accountReceived)).isEqualTo(1);
            } finally {
                submitWal.close();
                accountFreezeWal.close();
                service.close();
                orderInsertSlot1.close();
                orderUpdateSlot1.close();
                accountSlot1.close();
            }
        } finally {
            driver.close();
        }
    }

    @Test
    void settleWatermarkReservesFreezeAckAndSubmitCancelAndSettleBatchRecordRestores()
            throws Exception {
        Path aeronDir = tempDir.resolve("aeron-settle-watermark");
        Files.createDirectories(aeronDir);
        MediaDriver driver = MediaDriver.launch(new MediaDriver.Context()
                .aeronDirectoryName(aeronDir.toAbsolutePath().toString())
                .dirDeleteOnStart(true)
                .dirDeleteOnShutdown(true)
                .warnIfDirectoryExists(false));
        SlotStreamTopology topology = SlotStreamTopology.defaults();
        Path walRoot = tempDir.resolve("wal-settle-watermark");
        try (Aeron aeron = AeronSupport.connect(aeronDir)) {
            Subscription accountSlot1 = aeron.addSubscription(
                    CHANNEL, topology.accountRequestStream(1));
            Subscription orderUpdateSlot1 = aeron.addSubscription(
                    CHANNEL, topology.orderUpdateStream(1));
            Subscription orderInsertSlot1 = aeron.addSubscription(
                    CHANNEL, topology.orderInsertStream(1));
            List<SlotWalEnvelope.Envelope> accountReceived = new ArrayList<>();
            List<OrderSlotBatchCodec.Batch> updateReceived = new ArrayList<>();
            List<OrderSlotBatchCodec.Batch> insertReceived = new ArrayList<>();
            FragmentAssembler accountAssembler = new FragmentAssembler(
                    (buffer, offset, length, header) -> accountReceived.add(
                            SlotWalEnvelope.decode(bytes(buffer, offset, length))));
            FragmentAssembler updateAssembler = new FragmentAssembler(
                    (buffer, offset, length, header) -> updateReceived.add(
                            OrderSlotBatchCodec.decode(bytes(buffer, offset, length))));
            FragmentAssembler insertAssembler = new FragmentAssembler(
                    (buffer, offset, length, header) -> insertReceived.add(
                            OrderSlotBatchCodec.decode(bytes(buffer, offset, length))));
            // settle 水位初值 10_000：消费 1 条 freeze ack 后剩 9_999 < 10_000，下一轮占位失败。
            WalService service = WalService.start(
                    aeron, CHANNEL, topology, walRoot,
                    WalService.DEFAULT_MESSAGES_PER_FILE,
                    WalService.DEFAULT_COMMIT_INTERVAL_MILLIS,
                    WalService.DEFAULT_RING_CAPACITY,
                    WalService.DEFAULT_BATCH_RECORDS, 1L, 1L,
                    WalService.DEFAULT_FREEZE_ACK_WATERMARK,
                    WalService.DEFAULT_FREEZE_WATERMARK,
                    10_000, WalService.DEFAULT_FORCE_BATCH_RECORDS);
            Publication freezeAckWal = aeron.addPublication(
                    CHANNEL, topology.orderFreezeAckWalStream());
            Publication submitWal = aeron.addPublication(
                    CHANNEL, topology.orderSubmitWalStream());
            Publication settleWal = aeron.addPublication(
                    CHANNEL, topology.accountSettleWalStream());
            Runnable drainOrderQueues = () -> {
                orderUpdateSlot1.poll(updateAssembler, 256);
                orderInsertSlot1.poll(insertAssembler, 256);
            };
            try {
                assertThat(service.settleWatermark()).isEqualTo(10_000);

                // ① 占位 10_000 成功：消费 1 条 FREEZE_ACK，返还 9_999，净扣 1。
                offer(freezeAckWal, OrderIngressCodec.encodeFreezeAck(
                        1L, 1L, 101L, 1, (byte) 0, 1));
                awaitCondition("first freeze ack consumed", () -> {
                    drainOrderQueues.run();
                    return service.orderConsumed() == 1L;
                });
                awaitCondition("settle watermark charged for freeze ack",
                        () -> service.settleWatermark() == 9_999);
                awaitCondition("freeze-ack watermark unchanged by freeze ack consumption",
                        () -> service.freezeAckWatermark()
                                == WalService.DEFAULT_FREEZE_ACK_WATERMARK);

                // ② 水位 9_999 < 10_000：第二条 FREEZE_ACK 占位失败，跳过 freeze-ack 消费。
                offer(freezeAckWal, OrderIngressCodec.encodeFreezeAck(
                        2L, 2L, 101L, 1, (byte) 0, 1));
                long quietUntil = System.nanoTime() + 400_000_000L;
                while (System.nanoTime() < quietUntil) {
                    drainOrderQueues.run();
                    accountSlot1.poll(accountAssembler, 256);
                    LockSupport.parkNanos(1_000_000L);
                }
                assertThat(service.orderConsumed()).isEqualTo(1L);
                assertThat(service.settleWatermark()).isEqualTo(9_999);

                // ③ 同轮 submit cancel 也因 settle 水位占位失败被跳过（freeze 水位充足）：
                //    先占用的 freeze 占位在 settle 占位失败时回滚，freeze 水位保持不变。
                offer(submitWal, OrderIngressCodec.encodeCancel(3L, 3L, 101L, 1));
                quietUntil = System.nanoTime() + 300_000_000L;
                while (System.nanoTime() < quietUntil) {
                    drainOrderQueues.run();
                    LockSupport.parkNanos(1_000_000L);
                }
                assertThat(service.orderConsumed()).isEqualTo(1L);
                assertThat(service.settleWatermark()).isEqualTo(9_999);
                awaitCondition("freeze watermark rolled back when settle reserve fails",
                        () -> service.freezeWatermark()
                                == WalService.DEFAULT_FREEZE_WATERMARK);

                // ④ settle 批次记录回补 1 条水位：不路由到 Account Slot，accountConsumed 不变；
                //    水位回到 10_000 后放行第二条 FREEZE_ACK，消费后再次剩 9_999。
                offer(settleWal, SettleBatchRecordCodec.encode(1, 1L, 1));
                awaitCondition("second freeze ack consumed after settle record restore", () -> {
                    drainOrderQueues.run();
                    return service.orderConsumed() == 2L;
                });
                awaitCondition("settle watermark charged for second freeze ack",
                        () -> service.settleWatermark() == 9_999);
                assertThat(service.accountConsumed()).isZero();
                awaitCondition("account consumer stats flushed settle batch record", () ->
                        service.accountConsumerStatsJson()
                                .contains("\"settleBatchRecords\":1"));
                assertThat(service.accountConsumerStatsJson()).contains(
                        "\"settleWatermark\":",
                        "\"settleBatchRecords\":1",
                        "\"settleBatchRestoredRecords\":1");

                // ⑤ 再回补 1 条：submit 的 cancel 占位成功并消费，净扣 1。
                offer(settleWal, SettleBatchRecordCodec.encode(1, 2L, 1));
                awaitCondition("submit cancel consumed after restore", () -> {
                    drainOrderQueues.run();
                    return service.orderConsumed() == 3L;
                });
                awaitCondition("settle watermark charged for submit cancel",
                        () -> service.settleWatermark() == 9_999);

                // ⑥ 再回补 1 条：submit 的 newOrder 不占 settle 水位（全额返还），
                //    但由 freeze 水位占位净扣 1 条。
                offer(settleWal, SettleBatchRecordCodec.encode(1, 3L, 1));
                awaitCondition("settle watermark restored before new order",
                        () -> service.settleWatermark() == 10_000);
                offer(submitWal, OrderIngressCodec.encodeNewOrder(
                        4L, request(41L, 101L, 1, Side.BUY)));
                awaitCondition("new order consumed without occupying settle watermark", () -> {
                    drainOrderQueues.run();
                    return service.orderConsumed() == 4L;
                });
                awaitCondition("settle watermark unchanged for new order",
                        () -> service.settleWatermark() == 10_000);
                assertThat(service.freezeWatermark())
                        .isEqualTo(WalService.DEFAULT_FREEZE_WATERMARK - 1);

                // settle 批次记录从未作为账户命令路由到 Account Slot。
                for (int i = 0; i < 8; i++) {
                    accountSlot1.poll(accountAssembler, 256);
                }
                assertThat(accountReceived).isEmpty();
                long orderRecordDeadline = System.nanoTime() + 5_000_000_000L;
                while (orderRecordCount(updateReceived) + orderRecordCount(insertReceived) < 4) {
                    drainOrderQueues.run();
                    if (System.nanoTime() > orderRecordDeadline) {
                        throw new IllegalStateException(
                                "timeout waiting for routed order batches: update="
                                        + orderRecordCount(updateReceived)
                                        + " insert=" + orderRecordCount(insertReceived));
                    }
                    LockSupport.parkNanos(200_000L);
                }
                assertThat(orderRecordCount(updateReceived) + orderRecordCount(insertReceived))
                        .isEqualTo(4);
            } finally {
                freezeAckWal.close();
                submitWal.close();
                settleWal.close();
                service.close();
                accountSlot1.close();
                orderUpdateSlot1.close();
                orderInsertSlot1.close();
            }
        } finally {
            driver.close();
        }
    }

    @Test
    void freezeAckWatermarkAccountPollProcessesAtMostTenCompleteBatchMessages()
            throws Exception {
        Path aeronDir = tempDir.resolve("aeron-batch-cap");
        Files.createDirectories(aeronDir);
        MediaDriver driver = MediaDriver.launch(new MediaDriver.Context()
                .aeronDirectoryName(aeronDir.toAbsolutePath().toString())
                .dirDeleteOnStart(true)
                .dirDeleteOnShutdown(true)
                .warnIfDirectoryExists(false));
        SlotStreamTopology topology = SlotStreamTopology.defaults();
        Path walRoot = tempDir.resolve("wal-batch-cap");
        try (Aeron aeron = AeronSupport.connect(aeronDir)) {
            Subscription accountSlot1 = aeron.addSubscription(
                    CHANNEL, topology.accountRequestStream(1));
            List<SlotWalEnvelope.Envelope> accountReceived = new ArrayList<>();
            FragmentAssembler accountAssembler = new FragmentAssembler(
                    (buffer, offset, length, header) -> accountReceived.add(
                            SlotWalEnvelope.decode(bytes(buffer, offset, length))));
            WalService service = WalService.start(
                    aeron, CHANNEL, topology, walRoot,
                    WalService.DEFAULT_MESSAGES_PER_FILE,
                    WalService.DEFAULT_COMMIT_INTERVAL_MILLIS,
                    WalService.DEFAULT_RING_CAPACITY,
                    WalService.DEFAULT_BATCH_RECORDS, 1L, 1L,
                    10_000,
                    WalService.DEFAULT_FREEZE_WATERMARK,
                    WalService.DEFAULT_SETTLE_WATERMARK,
                    WalService.DEFAULT_FORCE_BATCH_RECORDS);
            Publication freezeWal = aeron.addPublication(
                    CHANNEL, topology.accountFreezeWalStream());
            Publication freezeAckWal = aeron.addPublication(
                    CHANNEL, topology.orderFreezeAckWalStream());
            try {
                // 917 条 FREEZE 批次 = 41,275B → 30 fragment；11 批共 10,087 条记录，
                // 按旧的 330 fragment 上限本可一次 poll 全取走（11×30=330）。
                // 现在按完整批次消息计数，每轮最多处理 10 条消息 → 10×917=9,170 条。
                List<AccountCommandCodec.Command> commands = new ArrayList<>(917);
                for (int i = 0; i < 917; i++) {
                    commands.add(new AccountCommandCodec.Freeze(
                            101L, 1_000_000L + i, 1_000_000L + i, 1, 0, 100L));
                }
                byte[] batch = AccountCommandBatchCodec.encodeFreezeCommands(commands);
                assertThat(batch.length).isEqualTo(41_275);
                for (int i = 0; i < 11; i++) {
                    offer(freezeWal, batch);
                }
                awaitCondition("first poll consumes exactly ten complete batches", () -> {
                    accountSlot1.poll(accountAssembler, 256);
                    return service.accountConsumed() == 9_170L;
                });
                awaitCondition("freeze-ack watermark charged for 9,170 records",
                        () -> service.freezeAckWatermark() == 830);
                // 水位 830 < 10,000：第 11 个批次留在 3100，不会在本轮或下一轮被消费。
                long quietUntil = System.nanoTime() + 200_000_000L;
                while (System.nanoTime() < quietUntil) {
                    accountSlot1.poll(accountAssembler, 256);
                    LockSupport.parkNanos(1_000_000L);
                }
                assertThat(service.accountConsumed()).isEqualTo(9_170L);
                assertThat(service.freezeAckWatermark()).isEqualTo(830);

                // FARC 回补 9,170 条：水位回到 10,000，放行第 11 个批次（917 条）。
                offer(freezeAckWal, FreezeAckBatchRecordCodec.encode(1, 1L, 9_170));
                awaitCondition("eleventh batch consumed after restore", () -> {
                    accountSlot1.poll(accountAssembler, 256);
                    return service.accountConsumed() == 10_087L;
                });
                awaitCondition("freeze-ack watermark charged for final 917 records",
                        () -> service.freezeAckWatermark() == 9_083);
                for (int i = 0; i < 8 && recordCount(accountReceived) < 10_087; i++) {
                    accountSlot1.poll(accountAssembler, 256);
                    LockSupport.parkNanos(200_000L);
                }
                assertThat(recordCount(accountReceived)).isEqualTo(10_087);
            } finally {
                freezeWal.close();
                freezeAckWal.close();
                service.close();
                accountSlot1.close();
            }
        } finally {
            driver.close();
        }
    }

    @Test
    void orderConsumerStatsReportsDispatchCountsAndStageTimings() throws Exception {
        Path aeronDir = tempDir.resolve("aeron-order-stats");
        Files.createDirectories(aeronDir);
        MediaDriver driver = MediaDriver.launch(new MediaDriver.Context()
                .aeronDirectoryName(aeronDir.toAbsolutePath().toString())
                .dirDeleteOnStart(true)
                .dirDeleteOnShutdown(true)
                .warnIfDirectoryExists(false));
        SlotStreamTopology topology = SlotStreamTopology.defaults();
        Path walRoot = tempDir.resolve("wal-order-stats");
        try (Aeron aeron = AeronSupport.connect(aeronDir)) {
            Subscription insertSlot1 = aeron.addSubscription(
                    CHANNEL, topology.orderInsertStream(1));
            Subscription updateSlot1 = aeron.addSubscription(
                    CHANNEL, topology.orderUpdateStream(1));
            List<OrderSlotBatchCodec.Batch> insertReceived = new ArrayList<>();
            List<OrderSlotBatchCodec.Batch> updateReceived = new ArrayList<>();
            FragmentAssembler insertAssembler = new FragmentAssembler(
                    (buffer, offset, length, header) -> insertReceived.add(
                            OrderSlotBatchCodec.decode(bytes(buffer, offset, length))));
            FragmentAssembler updateAssembler = new FragmentAssembler(
                    (buffer, offset, length, header) -> updateReceived.add(
                            OrderSlotBatchCodec.decode(bytes(buffer, offset, length))));
            WalService service = WalService.start(
                    aeron, CHANNEL, topology, walRoot,
                    WalService.DEFAULT_MESSAGES_PER_FILE,
                    WalService.DEFAULT_COMMIT_INTERVAL_MILLIS,
                    WalService.DEFAULT_RING_CAPACITY,
                    WalService.DEFAULT_BATCH_RECORDS,
                    WalService.DEFAULT_BATCH_MAX_WAIT_MILLIS,
                    60_000L);
            Publication submitWal = aeron.addPublication(
                    CHANNEL, topology.orderSubmitWalStream());
            Publication freezeAckWal = aeron.addPublication(
                    CHANNEL, topology.orderFreezeAckWalStream());
            try {
                for (int i = 0; i < 1_000; i++) {
                    long orderId = i + 1L;
                    offer(submitWal, OrderIngressCodec.encodeNewOrder(
                            orderId, request(orderId, 101L, 1, Side.BUY)));
                }
                for (int i = 0; i < 1_000; i++) {
                    long orderId = i + 1L;
                    offer(freezeAckWal, OrderIngressCodec.encodeFreezeAck(
                            orderId, orderId, 101L, 1, (byte) 0, 1));
                }
                long deadline = System.nanoTime() + 10_000_000_000L;
                while (orderRecordCount(insertReceived) + orderRecordCount(updateReceived)
                        < 2_000) {
                    insertSlot1.poll(insertAssembler, 256);
                    updateSlot1.poll(updateAssembler, 256);
                    if (System.nanoTime() > deadline) {
                        throw new IllegalStateException(
                                "timeout waiting for order batches: insert="
                                        + orderRecordCount(insertReceived)
                                        + " update=" + orderRecordCount(updateReceived));
                    }
                    LockSupport.parkNanos(200_000L);
                }

                awaitCondition("order consumer stats flushed", () -> {
                    String snapshot = service.orderConsumerStatsJson();
                    return snapshot.contains("\"recordsNewOrder\":1000")
                            && snapshot.contains("\"recordsFreezeAck\":1000")
                            && snapshot.contains(
                                    "\"flow\":\"order-wal.insert.ingress.total\",\"count\":1000,")
                            && snapshot.contains(
                                    "\"flow\":\"order-wal.insert.ingress.header\",\"count\":1000,")
                            && snapshot.contains(
                                    "\"flow\":\"order-wal.update.flush.offer\"")
                            && snapshot.contains("\"flow\":\"order-wal.loop.busy\"");
                });
                String json = service.orderConsumerStatsJson();
                long batchesInsert = jsonLong(json, "batchesInsert");
                long batchesUpdate = jsonLong(json, "batchesUpdate");
                assertThat(batchesInsert).isPositive();
                assertThat(batchesUpdate).isPositive();
                assertThat(json).contains(
                        "\"service\":\"wal\"",
                        "\"consumer\":\"wal-order-consumer\"",
                        "\"rates\":{\"decodedRecordsPerSec\":",
                        "\"coarse\":[{\"flow\":\"wal.order\",\"threads\":1,\"count\":2000,",
                        "\"avgUs\":",
                        "\"eventsPerSec\":",
                        "\"capacityEventsPerSec\":",
                        "\"busyPct\":",
                        "\"flow\":\"order-wal.loop.busy\"",
                        "\"pollCallsFreezeAck\":",
                        "\"pollCallsSubmit\":",
                        "\"recordsNewOrder\":1000",
                        "\"recordsFreezeAck\":1000",
                        "\"recordsCancel\":0",
                        "\"recordsInsert\":1000",
                        "\"recordsUpdate\":1000",
                        "\"decodedRecords\":2000",
                        "\"consumedRecords\":2000",
                        "\"distributedRecords\":2000",
                        "\"persistedRecords\":",
                        "\"errors\":0",
                        "\"flow\":\"order-wal.insert.ingress.total\",\"count\":1000,",
                        "\"flow\":\"order-wal.insert.ingress.header\",\"count\":1000,",
                        "\"flow\":\"order-wal.insert.flush.total\",\"count\":" + batchesInsert + ",",
                        "\"flow\":\"order-wal.update.ingress.total\",\"count\":1000,",
                        "\"flow\":\"order-wal.update.ingress.header\",\"count\":1000,",
                        "\"flow\":\"order-wal.update.flush.ring_publish\",\"count\":"
                                + batchesUpdate + ",",
                        "\"flow\":\"order-wal.update.flush.encode\",\"count\":"
                                + batchesUpdate + ",",
                        "\"flow\":\"order-wal.update.flush.offer\",\"count\":"
                                + batchesUpdate + ",",
                        "\"settleWatermark\":",
                        "\"freezeAckPollSkippedRounds\":",
                        "\"submitSettlePollSkippedRounds\":",
                        "\"flow\":\"order-wal.loop.poll.freeze-ack\"");
            } finally {
                submitWal.close();
                freezeAckWal.close();
                service.close();
                insertSlot1.close();
                updateSlot1.close();
            }
        } finally {
            driver.close();
        }
    }

    @Test
    void accountConsumerStatsReportsCoarseStagesAndCounters() throws Exception {
        Path aeronDir = tempDir.resolve("aeron-account-stats");
        Files.createDirectories(aeronDir);
        MediaDriver driver = MediaDriver.launch(new MediaDriver.Context()
                .aeronDirectoryName(aeronDir.toAbsolutePath().toString())
                .dirDeleteOnStart(true)
                .dirDeleteOnShutdown(true)
                .warnIfDirectoryExists(false));
        SlotStreamTopology topology = SlotStreamTopology.defaults();
        Path walRoot = tempDir.resolve("wal-account-stats");
        try (Aeron aeron = AeronSupport.connect(aeronDir)) {
            Subscription slot1Subscription = aeron.addSubscription(
                    CHANNEL, topology.accountRequestStream(1));
            List<SlotWalEnvelope.Envelope> received = new ArrayList<>();
            FragmentAssembler assembler = new FragmentAssembler(
                    (buffer, offset, length, header) -> received.add(
                            SlotWalEnvelope.decode(bytes(buffer, offset, length))));
            WalService service = WalService.start(aeron, CHANNEL, topology, walRoot);
            Publication freezeWal = aeron.addPublication(
                    CHANNEL, topology.accountFreezeWalStream());
            Publication settleWal = aeron.addPublication(
                    CHANNEL, topology.accountSettleWalStream());
            try {
                offer(freezeWal, AccountCommandBatchCodec.encode(List.of(
                        AccountCommandCodec.encodeFreeze(
                                101L, 11L, 11L, 1, 0, 100L))));
                offer(settleWal, AccountCommandBatchCodec.encodeSettleCommands(List.of(
                        new AccountCommandCodec.Release(101L, 11L, 0, 30L),
                        new AccountCommandCodec.SettleFill(
                                101L, 21L, 12L, 0, 200L, 1, 20L))));
                offer(settleWal, AccountCommandBatchCodec.encode(List.of(
                        AccountCommandCodec.encodeDeposit(
                                31L, 101L, 1, 1_000L))));

                long deadline = System.nanoTime() + 5_000_000_000L;
                while (recordCount(received) < 4) {
                    slot1Subscription.poll(assembler, 256);
                    if (System.nanoTime() > deadline) {
                        throw new IllegalStateException(
                                "timeout waiting for account batches: received="
                                        + recordCount(received));
                    }
                    LockSupport.parkNanos(200_000L);
                }

                awaitCondition("account consumer stats flushed", () -> {
                    String snapshot = service.accountConsumerStatsJson();
                    return snapshot.contains("\"consumer\":\"wal-account-consumer\"")
                            && snapshot.contains("\"recordsFreeze\":1")
                            && snapshot.contains("\"recordsRelease\":1")
                            && snapshot.contains("\"recordsSettle\":1")
                            && snapshot.contains("\"recordsDeposit\":1")
                            && snapshot.contains("\"distributedRecords\":4")
                            && snapshot.contains(
                                    "\"flow\":\"account-wal.ingress\",\"count\":4,")
                            && snapshot.contains("\"flow\":\"account-wal.loop.busy\"");
                });
                String json = service.accountConsumerStatsJson();
                assertThat(json).contains(
                        "\"service\":\"wal\"",
                        "\"consumer\":\"wal-account-consumer\"",
                        "\"rates\":{\"decodedRecordsPerSec\":",
                        "\"coarse\":[{\"flow\":\"wal.account\",\"threads\":1,\"count\":4,",
                        "\"avgUs\":",
                        "\"eventsPerSec\":",
                        "\"capacityEventsPerSec\":",
                        "\"busyPct\":",
                        "\"flow\":\"account-wal.ingress\",\"count\":4,",
                        "\"flow\":\"account-wal.flush.total\",\"count\":",
                        "\"flow\":\"account-wal.loop.busy\"",
                        "\"flow\":\"account-wal.loop.poll.settle\"",
                        "\"flow\":\"account-wal.loop.poll.freeze\"",
                        "\"flow\":\"account-wal.loop.flush-due\"",
                        "\"flow\":\"account-wal.loop.idle\"",
                        "\"ingressBreakdownSampleEvery\":",
                        "\"flow\":\"account-wal.ingress.header\"",
                        "\"flow\":\"account-wal.ingress.route\"",
                        "\"flow\":\"account-wal.ingress.pending_add\"",
                        "\"flow\":\"account-wal.message.copy\"",
                        "\"flow\":\"account-wal.message.dispatch\"",
                        "\"flow\":\"account-wal.batch.decode\"",
                        "\"flow\":\"account-wal.batch.watermark\"",
                        "\"flow\":\"account-wal.flush.assign\"",
                        "\"flow\":\"account-wal.flush.ring_publish\"",
                        "\"flow\":\"account-wal.flush.envelope_encode\"",
                        "\"flow\":\"account-wal.flush.offer\"",
                        "\"freezeAckWatermark\":",
                        "\"freezeWatermark\":",
                        "\"settleWatermark\":",
                        "\"settleBatchRecords\":0",
                        "\"settleBatchRestoredRecords\":0",
                        "\"freezeBatchRecords\":0",
                        "\"freezeBatchRestoredRecords\":0",
                        "\"settlePollSkippedRounds\":0");
            } finally {
                freezeWal.close();
                settleWal.close();
                service.close();
                slot1Subscription.close();
            }
        } finally {
            driver.close();
        }
    }

    private static OrderRequest request(
            long orderId, long userId, int symbolId, Side side) {
        return new OrderRequest(
                orderId, userId, symbolId, side.code(), (byte) 0,
                100L, 1L, "c-" + orderId, 1L);
    }

    private static byte[] bytes(
            org.agrona.DirectBuffer buffer, int offset, int length) {
        byte[] payload = new byte[length];
        buffer.getBytes(offset, payload);
        return payload;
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

    private static void awaitSize(
            Subscription[] subscriptions,
            FragmentHandler pollHandler,
            List<SlotWalEnvelope.Envelope>[] received,
            int slot,
            int expected) {
        long deadline = System.nanoTime() + 5_000_000_000L;
        while (recordCount(received[slot]) < expected) {
            for (Subscription subscription : subscriptions) {
                subscription.poll(pollHandler, 256);
            }
            if (recordCount(received[slot]) >= expected) {
                return;
            }
            if (System.nanoTime() > deadline) {
                throw new IllegalStateException(
                        "waiting for slot " + slot + " messages: expected=" + expected
                                + " received=" + recordCount(received[slot]));
            }
            LockSupport.parkNanos(200_000L);
        }
    }

    private static void awaitOrderSize(
            Subscription[] subscriptions,
            FragmentHandler pollHandler,
            List<OrderSlotBatchCodec.Batch>[] received,
            int slot,
            int expected) {
        long deadline = System.nanoTime() + 5_000_000_000L;
        while (orderRecordCount(received[slot]) < expected) {
            for (Subscription subscription : subscriptions) {
                subscription.poll(pollHandler, 256);
            }
            if (orderRecordCount(received[slot]) >= expected) {
                return;
            }
            if (System.nanoTime() > deadline) {
                throw new IllegalStateException(
                        "waiting for order slot " + slot + " records: expected=" + expected
                                + " received=" + orderRecordCount(received[slot]));
            }
            LockSupport.parkNanos(200_000L);
        }
    }

    private static int orderRecordCount(List<OrderSlotBatchCodec.Batch> received) {
        int count = 0;
        for (OrderSlotBatchCodec.Batch batch : received) {
            count += batch.recordCount();
        }
        return count;
    }

    private static List<OrderSlotBatchCodec.Record> orderRecords(
            List<OrderSlotBatchCodec.Batch> received) {
        List<OrderSlotBatchCodec.Record> records = new ArrayList<>();
        for (OrderSlotBatchCodec.Batch batch : sortedOrderBatches(received)) {
            records.addAll(batch.records());
        }
        return records;
    }

    private static List<OrderSlotBatchCodec.Batch> sortedOrderBatches(
            List<OrderSlotBatchCodec.Batch> received) {
        List<OrderSlotBatchCodec.Batch> sorted = new ArrayList<>(received);
        sorted.sort(java.util.Comparator.comparingLong(
                OrderSlotBatchCodec.Batch::sequence));
        return sorted;
    }

    private static List<Long> orderSequences(List<OrderSlotBatchCodec.Batch> received) {
        return sortedOrderBatches(received).stream()
                .map(OrderSlotBatchCodec.Batch::sequence).toList();
    }

    private static List<Long> sequences1To(int count) {
        return java.util.stream.LongStream.rangeClosed(1L, count).boxed().toList();
    }

    private static void pollOrderQueues(
            Subscription[] insertSubscriptions,
            Subscription[] updateSubscriptions,
            List<FragmentAssembler> assemblers) {
        for (int slot = 0; slot < insertSubscriptions.length; slot++) {
            insertSubscriptions[slot].poll(assemblers.get(slot * 2), 256);
            updateSubscriptions[slot].poll(assemblers.get(slot * 2 + 1), 256);
        }
    }

    private static void assertWalMatchesDeliveredRecords(
            Path walRoot, int slot,
            List<OrderSlotBatchCodec.Batch> insertReceived,
            List<OrderSlotBatchCodec.Batch> updateReceived) {
        List<OrderSlotBatchCodec.Batch> delivered = new ArrayList<>();
        delivered.addAll(insertReceived);
        delivered.addAll(updateReceived);
        delivered.sort(java.util.Comparator.comparingLong(
                OrderSlotBatchCodec.Batch::sequence));
        assertThat(delivered).extracting(OrderSlotBatchCodec.Batch::sequence)
                .containsExactlyElementsOf(sequences1To(delivered.size()));
        WalReadResult wal = new MessageWalReader(
                walRoot, MessageWalKind.ORDER, slot).readAll();
        assertThat(wal.batches()).hasSize(delivered.size());
        List<Long> expectedSequences = new ArrayList<>();
        List<byte[]> expectedPayloads = new ArrayList<>();
        for (int i = 0; i < delivered.size(); i++) {
            OrderSlotBatchCodec.Batch batch = delivered.get(i);
            WalBatchRecord stored = wal.batches().get(i);
            assertThat(stored.sequence()).isEqualTo(batch.sequence());
            assertThat(stored.slotSource()).isEqualTo(slot);
            assertThat(stored.recordCount()).isEqualTo(batch.recordCount());
            assertThat(stored.typeSource()).isEqualTo(
                    batch.lane() == OrderSlotBatchCodec.Lane.INSERT
                            ? WalBatchRecord.TypeSource.ORDER_INSERT
                            : WalBatchRecord.TypeSource.ORDER_UPDATE);
            for (int r = 0; r < batch.recordCount(); r++) {
                assertThat(stored.records().get(r))
                        .isEqualTo(batch.records().get(r).payload());
                expectedSequences.add(batch.sequence());
                expectedPayloads.add(batch.records().get(r).payload());
            }
        }
        assertThat(wal.records()).hasSize(expectedPayloads.size());
        assertThat(wal.records()).extracting(WalRecord::sequence)
                .containsExactlyElementsOf(expectedSequences);
        assertThat(wal.records()).extracting(WalRecord::payload)
                .containsExactlyElementsOf(expectedPayloads);
    }

    private static void assertWalMatchesDeliveredAccountRecords(
            Path walRoot, int slot, List<SlotWalEnvelope.Envelope> received) {
        List<SlotWalEnvelope.Envelope> delivered = new ArrayList<>(received);
        delivered.sort(java.util.Comparator.comparingLong(
                SlotWalEnvelope.Envelope::sequence));
        assertEnvelopeSequencesContiguous(delivered);
        WalReadResult wal = new MessageWalReader(
                walRoot, MessageWalKind.ACCOUNT, slot).readAll();
        assertThat(wal.batches()).hasSize(delivered.size());
        List<Long> expectedSequences = new ArrayList<>();
        List<byte[]> expectedPayloads = new ArrayList<>();
        for (int i = 0; i < delivered.size(); i++) {
            SlotWalEnvelope.Envelope envelope = delivered.get(i);
            WalBatchRecord stored = wal.batches().get(i);
            assertThat(stored.sequence()).isEqualTo(envelope.sequence());
            assertThat(stored.slotSource()).isEqualTo(slot);
            assertThat(stored.typeSource()).isEqualTo(WalBatchRecord.TypeSource.ACCOUNT);
            assertThat(stored.recordCount()).isEqualTo(envelope.recordCount());
            for (int r = 0; r < envelope.recordCount(); r++) {
                assertThat(stored.records().get(r))
                        .isEqualTo(envelope.records().get(r).payload());
                expectedSequences.add(envelope.sequence());
                expectedPayloads.add(envelope.records().get(r).payload());
            }
        }
        assertThat(wal.records()).hasSize(expectedPayloads.size());
        assertThat(wal.records()).extracting(WalRecord::sequence)
                .containsExactlyElementsOf(expectedSequences);
        assertThat(wal.records()).extracting(WalRecord::payload)
                .containsExactlyElementsOf(expectedPayloads);
    }

    private static void assertEnvelopeSequencesContiguous(
            List<SlotWalEnvelope.Envelope> received) {
        List<SlotWalEnvelope.Envelope> sorted = new ArrayList<>(received);
        sorted.sort(java.util.Comparator.comparingLong(
                SlotWalEnvelope.Envelope::sequence));
        assertThat(sorted).extracting(SlotWalEnvelope.Envelope::sequence)
                .containsExactlyElementsOf(sequences1To(sorted.size()));
    }

    private static int recordCount(List<SlotWalEnvelope.Envelope> received) {
        int count = 0;
        for (SlotWalEnvelope.Envelope envelope : received) {
            count += envelope.recordCount();
        }
        return count;
    }

    private static List<SlotWalEnvelope.Record> records(
            List<SlotWalEnvelope.Envelope> received) {
        List<SlotWalEnvelope.Record> records = new ArrayList<>();
        for (SlotWalEnvelope.Envelope envelope : received) {
            records.addAll(envelope.records());
        }
        return records;
    }

    private static void awaitWalsFlushed(
            WalService service, long expectedOrderPersisted, long expectedAccountPersisted) {
        awaitCondition("WAL records persisted and flushed", () ->
                service.orderPersisted() == expectedOrderPersisted
                        && service.accountPersisted() == expectedAccountPersisted
                        && writerPendingRecords() == 0L);
    }

    private static long writerPendingRecords() {
        return QueueMetricsRegistry.snapshot().stream()
                .filter(snapshot -> snapshot.name().endsWith("-writer-pending-records"))
                .filter(snapshot -> snapshot.name().startsWith("wal-order-slot-")
                        || snapshot.name().startsWith("wal-account-slot-"))
                .mapToLong(QueueSnapshot::size)
                .sum();
    }

    private static long accountSequence(WalConsumedCommit commit, int slot) {
        return commit.progress().stream()
                .filter(item -> item.slotSource() == slot
                        && item.msgType() == WalConsumedMsgType.ACCOUNT)
                .mapToLong(WalConsumedProgress::sequence)
                .findFirst()
                .orElse(0L);
    }

    private static void awaitCondition(String description, BooleanSupplier condition) {
        long deadline = System.nanoTime() + 5_000_000_000L;
        while (!condition.getAsBoolean()) {
            if (System.nanoTime() > deadline) {
                throw new IllegalStateException("timeout waiting for " + description);
            }
            LockSupport.parkNanos(1_000_000L);
        }
    }

    private static List<String> slotWriterThreadNames() {
        return Thread.getAllStackTraces().keySet().stream()
                .map(Thread::getName)
                .filter(name -> (name.startsWith("wal-order-slot-")
                                || name.startsWith("wal-account-slot-"))
                        && name.endsWith("-writer"))
                .toList();
    }

    private static long jsonLong(String json, String field) {
        java.util.regex.Matcher matcher = java.util.regex.Pattern
                .compile("\"" + java.util.regex.Pattern.quote(field) + "\":(\\d+)")
                .matcher(json);
        if (!matcher.find()) {
            throw new AssertionError("json field not found: " + field + " in " + json);
        }
        return Long.parseLong(matcher.group(1));
    }
}
