package com.exchange.history;

import static org.assertj.core.api.Assertions.assertThat;

import com.exchange.common.history.FundsFlowRecord;
import com.exchange.common.history.FundsOp;
import com.exchange.common.history.OrderHistoryRecord;
import com.exchange.common.history.TradeHistoryRecord;
import com.exchange.common.rpc.FundsFlowBatchCodec;
import com.exchange.common.rpc.OrderHistoryBatchCodec;
import com.exchange.common.rpc.TradeHistoryBatchCodec;
import com.exchange.transport.aeron.AeronSupport;
import io.aeron.Aeron;
import io.aeron.Publication;
import io.aeron.driver.MediaDriver;
import java.io.IOException;
import java.net.DatagramSocket;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.LockSupport;
import org.agrona.concurrent.UnsafeBuffer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class ArchiveReplayConsumerTest {

    private static final String CHANNEL = "aeron:ipc";
    private static final int[] ORDER_STREAMS = {1_300, 1_301};
    private static final int[] TRADE_STREAMS = {1_400, 1_401};
    private static final int FUNDS_STREAM = 1_600;

    @TempDir
    Path tempDir;

    @Test
    void recordsStreamsIntoArchiveAndReplaysThemIntoOrderHistoryAndTradeTables() throws Exception {
        Path aeronDir = tempDir.resolve("aeron");
        MediaDriver driver = launchDriver(aeronDir);
        Aeron aeron = null;
        HistoryArchive archive = null;
        ArchiveReplayConsumer consumer = null;
        try {
            aeron = AeronSupport.connect(aeronDir);
            HistoryArchiveConfig config = archiveConfig();
            archive = HistoryArchive.launch(aeronDir, config, CHANNEL, aeron);
            CapturingOrderWriter orderWriter = new CapturingOrderWriter();
            CapturingTradeWriter tradeWriter = new CapturingTradeWriter();
            CapturingFundsFlowWriter fundsWriter = new CapturingFundsFlowWriter();
            InMemoryCheckpointStore store = new InMemoryCheckpointStore();
            consumer = new ArchiveReplayConsumer(
                    aeron, archive, config, ORDER_STREAMS, TRADE_STREAMS, FUNDS_STREAM,
                    orderWriter, tradeWriter, fundsWriter, store, 50L);
            consumer.start();

            try (Publication orderPub = aeron.addPublication(CHANNEL, ORDER_STREAMS[1]);
                    Publication tradePub = aeron.addPublication(CHANNEL, TRADE_STREAMS[0]);
                    Publication fundsPub = aeron.addPublication(CHANNEL, FUNDS_STREAM)) {
                OrderHistoryRecord first = new OrderHistoryRecord(
                        42L, 101L, 1, (byte) 1, (byte) 3, 99L, 10L, 4L, 6L,
                        1_700_000_000_000_000L, 1_700_000_000_005_000L);
                TradeHistoryRecord trade = new TradeHistoryRecord(
                        11L, 1, 100L, 2L, 200L, 7L, 8L, (byte) 0,
                        1_700_000_000_001_000L);
                FundsFlowRecord funds = new FundsFlowRecord(
                        1L, 101L, 1, FundsOp.FREEZE, 7L, 0L,
                        1_000L, 999_000L, 1_000L, 1_700_000_000_000_000L);
                offer(orderPub, OrderHistoryBatchCodec.encode(1, List.of(first)));
                offer(tradePub, TradeHistoryBatchCodec.encode(0, List.of(trade)));
                offer(fundsPub, FundsFlowBatchCodec.encode(0, List.of(funds)));

                await(() -> orderWriter.received.size() == 1
                        && tradeWriter.received.size() == 1
                        && fundsWriter.received.size() == 1
                        && store.get(ORDER_STREAMS[1]) != null
                        && store.get(TRADE_STREAMS[0]) != null
                        && store.get(FUNDS_STREAM) != null, 15_000L);

                assertThat(orderWriter.received).containsExactly(first);
                assertThat(tradeWriter.received).containsExactly(trade);
                assertThat(fundsWriter.received).containsExactly(funds);
                AeronCheckpoint orderCheckpoint = store.get(ORDER_STREAMS[1]);
                AeronCheckpoint tradeCheckpoint = store.get(TRADE_STREAMS[0]);
                AeronCheckpoint fundsCheckpoint = store.get(FUNDS_STREAM);
                assertThat(orderCheckpoint.kind())
                        .isEqualTo(AeronCheckpoint.KIND_ORDER_HISTORY);
                assertThat(orderCheckpoint.recordingId()).isNotNegative();
                assertThat(orderCheckpoint.position()).isPositive();
                assertThat(tradeCheckpoint.kind()).isEqualTo(AeronCheckpoint.KIND_TRADE);
                assertThat(tradeCheckpoint.recordingId()).isNotNegative();
                assertThat(tradeCheckpoint.position()).isPositive();
                assertThat(fundsCheckpoint.kind())
                        .isEqualTo(AeronCheckpoint.KIND_FUNDS_FLOW);
                assertThat(fundsCheckpoint.recordingId()).isNotNegative();
                assertThat(fundsCheckpoint.position()).isPositive();

                OrderHistoryRecord second = new OrderHistoryRecord(
                        43L, 102L, 1, (byte) 0, (byte) 2, 98L, 5L, 5L, 0L,
                        1_700_000_000_002_000L, 1_700_000_000_006_000L);
                offer(orderPub, OrderHistoryBatchCodec.encode(1, List.of(second)));
                await(() -> orderWriter.received.size() == 2
                        && store.get(ORDER_STREAMS[1]).position()
                                > orderCheckpoint.position(), 10_000L);

                assertThat(orderWriter.received).containsExactly(first, second);
                assertThat(consumer.statusJson())
                        .contains("\"records\":4")
                        .contains("\"kind\":\"ORDER_HISTORY\"")
                        .contains("\"kind\":\"TRADE\"")
                        .contains("\"kind\":\"FUNDS_FLOW\"");
            }
        } finally {
            if (consumer != null) {
                consumer.close();
            }
            if (archive != null) {
                archive.close();
            }
            if (aeron != null) {
                aeron.close();
            }
            driver.close();
        }
    }

    @Test
    void resumesFromCheckpointAfterHistoryRestartWithoutReplayingOldBatches() throws Exception {
        Path aeronDir = tempDir.resolve("aeron");
        MediaDriver driver = launchDriver(aeronDir);
        Aeron aeron = null;
        try {
            aeron = AeronSupport.connect(aeronDir);
            HistoryArchiveConfig config = archiveConfig();
            InMemoryCheckpointStore store = new InMemoryCheckpointStore();
            CapturingOrderWriter orderWriter = new CapturingOrderWriter();
            CapturingTradeWriter tradeWriter = new CapturingTradeWriter();
            CapturingFundsFlowWriter fundsWriter = new CapturingFundsFlowWriter();
            OrderHistoryRecord first = new OrderHistoryRecord(
                    42L, 101L, 1, (byte) 1, (byte) 3, 99L, 10L, 4L, 6L,
                    1_700_000_000_000_000L, 1_700_000_000_005_000L);
            OrderHistoryRecord second = new OrderHistoryRecord(
                    43L, 102L, 1, (byte) 0, (byte) 2, 98L, 5L, 5L, 0L,
                    1_700_000_000_002_000L, 1_700_000_000_006_000L);

            HistoryArchive archive1 = HistoryArchive.launch(aeronDir, config, CHANNEL, aeron);
            ArchiveReplayConsumer consumer1 = new ArchiveReplayConsumer(
                    aeron, archive1, config, ORDER_STREAMS, TRADE_STREAMS, FUNDS_STREAM,
                    orderWriter, tradeWriter, fundsWriter, store, 50L);
            try (Publication orderPub = aeron.addPublication(CHANNEL, ORDER_STREAMS[0])) {
                consumer1.start();
                offer(orderPub, OrderHistoryBatchCodec.encode(0, List.of(first)));
                await(() -> orderWriter.received.size() == 1
                        && store.get(ORDER_STREAMS[0]) != null, 15_000L);
                AeronCheckpoint beforeRestart = store.get(ORDER_STREAMS[0]);
                assertThat(beforeRestart).isNotNull();

                // 模拟 history 进程重启：先停回放消费者（flush checkpoint），再停 Archive
                consumer1.close();
                archive1.close();

                HistoryArchive archive2 = HistoryArchive.launch(aeronDir, config, CHANNEL, aeron);
                ArchiveReplayConsumer consumer2 = new ArchiveReplayConsumer(
                        aeron, archive2, config, ORDER_STREAMS, TRADE_STREAMS, FUNDS_STREAM,
                        orderWriter, tradeWriter, fundsWriter, store, 50L);
                try {
                    consumer2.start();
                    // 发布端在 Archive 重启后继续发；offer 会阻塞到新的录制订阅连上
                    offer(orderPub, OrderHistoryBatchCodec.encode(0, List.of(second)));
                    await(() -> orderWriter.received.size() == 2
                            && store.get(ORDER_STREAMS[0]) != null
                            && store.get(ORDER_STREAMS[0]).recordingId()
                                    > beforeRestart.recordingId(), 15_000L);

                    // 旧批次不重复回放，只收到重启后新增的一条
                    assertThat(orderWriter.received).containsExactly(first, second);
                    AeronCheckpoint afterRestart = store.get(ORDER_STREAMS[0]);
                    assertThat(afterRestart.recordingId())
                            .isGreaterThan(beforeRestart.recordingId());
                    assertThat(afterRestart.position()).isPositive();
                } finally {
                    consumer2.close();
                    archive2.close();
                }
            }
        } finally {
            if (aeron != null) {
                aeron.close();
            }
            driver.close();
        }
    }

    @Test
    void updatesFundsFlowCheckpointOncePerInsertedBatch() throws Exception {
        Path aeronDir = tempDir.resolve("aeron");
        MediaDriver driver = launchDriver(aeronDir);
        Aeron aeron = null;
        HistoryArchive archive = null;
        ArchiveReplayConsumer consumer = null;
        try {
            aeron = AeronSupport.connect(aeronDir);
            HistoryArchiveConfig config = archiveConfig();
            archive = HistoryArchive.launch(aeronDir, config, CHANNEL, aeron);
            CapturingOrderWriter orderWriter = new CapturingOrderWriter();
            CapturingTradeWriter tradeWriter = new CapturingTradeWriter();
            CapturingFundsFlowWriter fundsWriter = new CapturingFundsFlowWriter();
            InMemoryCheckpointStore store = new InMemoryCheckpointStore();
            consumer = new ArchiveReplayConsumer(
                    aeron, archive, config, ORDER_STREAMS, TRADE_STREAMS, FUNDS_STREAM,
                    orderWriter, tradeWriter, fundsWriter, store, 30L);
            consumer.start();

            FundsFlowRecord first = new FundsFlowRecord(
                    1L, 101L, 1, FundsOp.DEPOSIT, 0L, 0L,
                    10_000L, 10_000L, 0L, 1_700_000_000_000_000L);
            FundsFlowRecord second = new FundsFlowRecord(
                    2L, 101L, 1, FundsOp.FREEZE, 7L, 0L,
                    1_000L, 9_000L, 1_000L, 1_700_000_000_001_000L);
            FundsFlowRecord third = new FundsFlowRecord(
                    3L, 101L, 1, FundsOp.RELEASE, 7L, 0L,
                    1_000L, 10_000L, 0L, 1_700_000_000_002_000L);
            try (Publication fundsPub = aeron.addPublication(CHANNEL, FUNDS_STREAM)) {
                offer(fundsPub, FundsFlowBatchCodec.encode(0, List.of(first, second)));
                await(() -> fundsWriter.received.size() == 2
                        && store.get(FUNDS_STREAM) != null
                        && store.get(FUNDS_STREAM).position() > 0L, 15_000L);
                AeronCheckpoint afterFirstBatch = store.get(FUNDS_STREAM);
                int savesAfterFirstBatch = store.savesFor(FUNDS_STREAM);
                assertThat(afterFirstBatch.kind())
                        .isEqualTo(AeronCheckpoint.KIND_FUNDS_FLOW);

                offer(fundsPub, FundsFlowBatchCodec.encode(1, List.of(third)));
                await(() -> fundsWriter.received.size() == 3
                        && store.get(FUNDS_STREAM).position()
                                > afterFirstBatch.position(), 15_000L);

                // 一批记录全部写入 QuestDB 后只推进一次 checkpoint。
                assertThat(store.savesFor(FUNDS_STREAM))
                        .isEqualTo(savesAfterFirstBatch + 1);
                assertThat(fundsWriter.received).containsExactly(first, second, third);
            }
        } finally {
            if (consumer != null) {
                consumer.close();
            }
            if (archive != null) {
                archive.close();
            }
            if (aeron != null) {
                aeron.close();
            }
            driver.close();
        }
    }

    @Test
    void retriesPendingReplayBatchWhenQuestDbIsTemporarilyUnavailable() throws Exception {
        Path aeronDir = tempDir.resolve("aeron");
        MediaDriver driver = launchDriver(aeronDir);
        Aeron aeron = null;
        HistoryArchive archive = null;
        ArchiveReplayConsumer consumer = null;
        try {
            aeron = AeronSupport.connect(aeronDir);
            HistoryArchiveConfig config = archiveConfig();
            archive = HistoryArchive.launch(aeronDir, config, CHANNEL, aeron);
            CapturingOrderWriter orderWriter = new CapturingOrderWriter();
            orderWriter.failNext.set(2);
            CapturingTradeWriter tradeWriter = new CapturingTradeWriter();
            CapturingFundsFlowWriter fundsWriter = new CapturingFundsFlowWriter();
            InMemoryCheckpointStore store = new InMemoryCheckpointStore();
            consumer = new ArchiveReplayConsumer(
                    aeron, archive, config, ORDER_STREAMS, TRADE_STREAMS, FUNDS_STREAM,
                    orderWriter, tradeWriter, fundsWriter, store, 30L);
            consumer.start();

            OrderHistoryRecord record = new OrderHistoryRecord(
                    42L, 101L, 1, (byte) 1, (byte) 3, 99L, 10L, 4L, 6L,
                    1_700_000_000_000_000L, 1_700_000_000_005_000L);
            try (Publication orderPub = aeron.addPublication(CHANNEL, ORDER_STREAMS[0])) {
                offer(orderPub, OrderHistoryBatchCodec.encode(0, List.of(record)));
                await(() -> orderWriter.received.size() == 1
                        && store.get(ORDER_STREAMS[0]) != null, 15_000L);

                assertThat(orderWriter.received).containsExactly(record);
                assertThat(orderWriter.tryCalls.get()).isGreaterThanOrEqualTo(3);
                assertThat(consumer.statusJson()).contains("\"writeRetries\":1");
            }
        } finally {
            if (consumer != null) {
                consumer.close();
            }
            if (archive != null) {
                archive.close();
            }
            if (aeron != null) {
                aeron.close();
            }
            driver.close();
        }
    }

    private MediaDriver launchDriver(Path aeronDir) throws IOException {
        Files.createDirectories(aeronDir);
        return MediaDriver.launch(new MediaDriver.Context()
                .aeronDirectoryName(aeronDir.toAbsolutePath().toString())
                .ipcTermBufferLength(1 * 1024 * 1024)
                .dirDeleteOnStart(true)
                .dirDeleteOnShutdown(true)
                .warnIfDirectoryExists(false));
    }

    private HistoryArchiveConfig archiveConfig() throws IOException {
        return new HistoryArchiveConfig(
                tempDir.resolve("archive"),
                "aeron:udp?endpoint=localhost:" + freeUdpPort(),
                16 * 1024 * 1024,
                0,
                "aeron:ipc",
                5_000,
                5_100);
    }

    private static int freeUdpPort() throws IOException {
        try (DatagramSocket socket = new DatagramSocket(0)) {
            return socket.getLocalPort();
        }
    }

    private static void offer(Publication publication, byte[] payload) {
        UnsafeBuffer buffer = new UnsafeBuffer(payload);
        long deadline = System.nanoTime() + 15_000_000_000L;
        while (System.nanoTime() < deadline) {
            if (publication.offer(buffer, 0, payload.length) >= 0L) {
                return;
            }
            LockSupport.parkNanos(100_000L);
        }
        throw new AssertionError("history batch offer timed out");
    }

    private static void await(java.util.function.BooleanSupplier condition, long timeoutMillis) {
        long deadline = System.nanoTime() + timeoutMillis * 1_000_000L;
        while (System.nanoTime() < deadline) {
            if (condition.getAsBoolean()) {
                return;
            }
            LockSupport.parkNanos(200_000L);
        }
        throw new AssertionError("condition timed out after " + timeoutMillis + "ms");
    }

    private static final class CapturingOrderWriter implements OrderHistoryWriter {
        final List<OrderHistoryRecord> received =
                Collections.synchronizedList(new ArrayList<>());
        final AtomicInteger failNext = new AtomicInteger();
        final AtomicInteger tryCalls = new AtomicInteger();

        @Override
        public void write(List<OrderHistoryRecord> records) {
            capture(records);
        }

        @Override
        public boolean tryWrite(List<OrderHistoryRecord> records) {
            tryCalls.incrementAndGet();
            if (failNext.getAndUpdate(value -> value > 0 ? value - 1 : 0) > 0) {
                return false;
            }
            capture(records);
            return true;
        }

        /** 回放消费端记录为池化复用对象，断言方保存独立副本。 */
        private void capture(List<OrderHistoryRecord> records) {
            for (OrderHistoryRecord record : records) {
                received.add(record.copy());
            }
        }
    }

    private static final class CapturingTradeWriter implements TradeHistoryWriter {
        final List<TradeHistoryRecord> received =
                Collections.synchronizedList(new ArrayList<>());

        @Override
        public void write(List<TradeHistoryRecord> records) {
            capture(records);
        }

        @Override
        public boolean tryWrite(List<TradeHistoryRecord> records) {
            capture(records);
            return true;
        }

        /** 回放消费端记录为池化复用对象，断言方保存独立副本。 */
        private void capture(List<TradeHistoryRecord> records) {
            for (TradeHistoryRecord record : records) {
                received.add(record.copy());
            }
        }
    }

    private static final class CapturingFundsFlowWriter implements FundsFlowWriter {
        final List<FundsFlowRecord> received =
                Collections.synchronizedList(new ArrayList<>());
        final AtomicInteger failNext = new AtomicInteger();
        final AtomicInteger tryCalls = new AtomicInteger();

        @Override
        public void write(List<FundsFlowRecord> records) {
            capture(records);
        }

        @Override
        public boolean tryWrite(List<FundsFlowRecord> records) {
            tryCalls.incrementAndGet();
            if (failNext.getAndUpdate(value -> value > 0 ? value - 1 : 0) > 0) {
                return false;
            }
            capture(records);
            return true;
        }

        /** 回放消费端记录为池化复用对象，断言方保存独立副本。 */
        private void capture(List<FundsFlowRecord> records) {
            for (FundsFlowRecord record : records) {
                received.add(record.copy());
            }
        }
    }

    private static final class InMemoryCheckpointStore implements AeronCheckpointStore {
        private final Map<Integer, AeronCheckpoint> checkpoints = new ConcurrentHashMap<>();
        private final Map<Integer, AtomicInteger> savesByStream = new ConcurrentHashMap<>();
        final AtomicLong saves = new AtomicLong();

        @Override
        public Map<Integer, AeronCheckpoint> load() {
            return Map.copyOf(checkpoints);
        }

        @Override
        public void save(AeronCheckpoint checkpoint) {
            checkpoints.put(checkpoint.streamId(), checkpoint);
            savesByStream.computeIfAbsent(checkpoint.streamId(), id -> new AtomicInteger())
                    .incrementAndGet();
            saves.incrementAndGet();
        }

        AeronCheckpoint get(int streamId) {
            return checkpoints.get(streamId);
        }

        int savesFor(int streamId) {
            AtomicInteger count = savesByStream.get(streamId);
            return count == null ? 0 : count.get();
        }
    }
}
