package com.exchange.order.backup;

import static org.assertj.core.api.Assertions.assertThat;

import com.exchange.common.api.OrderQueryResult;
import com.exchange.common.api.OrderRequest;
import com.exchange.common.api.OrderSummary;
import com.exchange.common.backup.BackupModule;
import com.exchange.common.backup.BackupRecord;
import com.exchange.common.backup.InMemoryBackupAdminPort;
import com.exchange.common.market.OrderBookSnapshot;
import com.exchange.common.market.OrderStatus;
import com.exchange.common.market.Side;
import com.exchange.common.rpc.OrderIngressCodec;
import com.exchange.order.entrust.OrderService;
import com.exchange.wal.MessageWalKind;
import com.exchange.wal.MessageWalWriter;
import com.exchange.wal.WalBatchRecord;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.charset.StandardCharsets;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

/**
 * Order 备份模式：从 WAL 回放 newOrder/freezeAck/cancel 重建委托与盘口状态，
 * 通过 admin 备份表恢复/保存，只加载非最新完整 WAL 文件。
 */
class OrderBackupReplayerTest {

    private static final int SYMBOL_BTC = 1;
    private static final int SLOT_COUNT = 2;
    private static final int RECORDS_IN_FIRST_FILE = 12;

    @TempDir
    Path tempDir;

    @Test
    void replaysOrderWalSavesBackupAndRestoresFromBackupTable() throws Exception {
        Path walRoot = tempDir.resolve("wal");
        Path backupDir = tempDir.resolve("backup");
        Map<Integer, OrderService.EngineSpec> specs = specs();
        int slot = slotOf(SYMBOL_BTC);
        InMemoryBackupAdminPort admin = new InMemoryBackupAdminPort();

        writeTwelveRecordsAndRollLatestFile(walRoot, slot);
        OrderBackupReplayer replayer =
                new OrderBackupReplayer(walRoot, SLOT_COUNT, specs, admin, backupDir, 5_000_000L);
        try {
            // 只加载非最新的第一个 WAL 文件，最新空文件不加载
            assertThat(replayer.replayAvailable()).isEqualTo(12L);
            assertThat(replayer.handledCount(slot)).isEqualTo(12L);
            assertThat(replayer.appliedRecords(slot)).isEqualTo(12L);
            // 整文件执行后写一份内存记录明文 JSON 备份并保存一条备份路径记录
            assertThat(replayer.savedRecords(slot)).isEqualTo(1L);
            assertThat(replayer.lastSequence(slot)).isEqualTo(12L);
            assertThat(replayer.newOrderCount(slot)).isEqualTo(6L);
            assertThat(replayer.freezeAckCount(slot)).isEqualTo(5L);
            assertThat(replayer.cancelCount(slot)).isEqualTo(1L);
            assertThat(replayer.decodeErrors(slot)).isZero();
            assertThat(replayer.isFailed(slot)).isFalse();

            assertOrderState(replayer.service(slot));
            assertThat(replayer.service(0).queryAdminOrders(0, 0L, 0, 0, 100).total())
                    .isZero();
            assertThat(replayer.handledCount(0)).isZero();

            // 备份记录（内存备份 JSON 文件路径 + WAL 位点）已通过 admin 接口保存
            BackupRecord latest = admin.findLatest(BackupModule.ORDER, slot).orElseThrow();
            assertThat(latest.walSequence()).isEqualTo(12L);
            assertThat(latest.walFileIndex()).isZero();
            Path backupFile = Path.of(latest.backupPath());
            assertThat(Files.exists(backupFile)).isTrue();
            assertThat(backupFile.getFileName().toString()).endsWith(".json");
            String json = Files.readString(backupFile, StandardCharsets.UTF_8);
            // 明文 JSON 直接记录委托/订单簿记录集，不做 encode
            JsonNode document = new JsonMapper().readTree(json);
            assertThat(document.get("module").asText()).isEqualTo("ORDER");
            assertThat(document.get("slot").asInt()).isEqualTo(slot);
            assertThat(document.get("walSequence").asLong()).isEqualTo(12L);
            assertThat(document.get("orders").size()).isEqualTo(2);
            assertThat(document.get("books").size()).isEqualTo(1);
            assertThat(document.get("books").get(0).get("orders").size()).isEqualTo(1);
            List<BackupRecord> stored =
                    admin.listRecords(BackupModule.ORDER, slot, 0L, null, 100);
            assertThat(stored).hasSize(1);
            assertThat(stored).extracting(BackupRecord::walSequence)
                    .containsExactly(12L);
        } finally {
            replayer.close();
        }

        // 新实例启动：读取最新备份记录的 JSON 文件恢复历史内存记录，从备份位点继续
        OrderBackupReplayer restarted =
                new OrderBackupReplayer(walRoot, SLOT_COUNT, specs, admin, backupDir, 5_000_000L);
        try {
            restarted.restoreFromBackup();
            // 恢复的内存记录条数：活动委托 2 条 + 订单簿挂单 1 条
            assertThat(restarted.restoredRecords(slot)).isEqualTo(3L);
            assertOrderState(restarted.service(slot));

            assertThat(restarted.replayAvailable()).isZero();
            assertThat(restarted.appliedRecords(slot)).isZero();
            assertThat(restarted.duplicateRecords(slot)).isZero();
            assertThat(restarted.lastSequence(slot)).isEqualTo(12L);
            assertThat(restarted.savedRecords(slot)).isZero();
            assertOrderState(restarted.service(slot));
        } finally {
            restarted.close();
        }
    }

    @Test
    void waitsForLatestFileToBecomeNonLatestBeforeLoading() throws Exception {
        Path walRoot = tempDir.resolve("wal-follow");
        Map<Integer, OrderService.EngineSpec> specs = specs();
        int slot = slotOf(SYMBOL_BTC);
        InMemoryBackupAdminPort admin = new InMemoryBackupAdminPort();
        MessageWalWriter writer =
                new MessageWalWriter(walRoot, MessageWalKind.ORDER, slot, 2);
        OrderBackupReplayer replayer =
                new OrderBackupReplayer(walRoot, SLOT_COUNT, specs, admin,
                        tempDir.resolve("backup"), 5_000_000L);
        try {
            // 仅 1 条记录：当前文件仍是最新文件，不加载
            writer.append(1L, OrderIngressCodec.encodeNewOrder(
                    11L, request(1L, 202L, Side.SELL, 100L, 5L)));
            writer.commit();
            assertThat(replayer.replayAvailable()).isZero();

            // 填满当前文件（2 条）但它仍是最新文件，依然不加载
            writer.append(2L, OrderIngressCodec.encodeFreezeAck(
                    1L, 1L, 202L, SYMBOL_BTC, (byte) 0, 0));
            writer.commit();
            assertThat(replayer.replayAvailable()).isZero();
            assertThat(replayer.handledCount(slot)).isZero();

            replayer.startFollowing();
            // 第 3 条记录触发滚动到新文件：旧文件成为非最新文件后被加载
            writer.append(3L, OrderIngressCodec.encodeNewOrder(
                    12L, request(2L, 101L, Side.BUY, 100L, 5L)));
            writer.commit();
            awaitHandled(replayer, slot, 2L);
            assertThat(replayer.lastSequence(slot)).isEqualTo(2L);
            assertThat(admin.findLatest(BackupModule.ORDER, slot).orElseThrow().walSequence())
                    .isEqualTo(2L);
            assertThat(replayer.service(slot).queryAdminOrders(0, 0L, 0, 0, 100).total())
                    .isEqualTo(1);

            // 第 4 条填满新文件，第 5 条再次滚动后加载第 3/4 条（成交完成）
            writer.append(4L, OrderIngressCodec.encodeFreezeAck(
                    2L, 2L, 101L, SYMBOL_BTC, (byte) 0, 0));
            writer.append(5L, OrderIngressCodec.encodeNewOrder(
                    13L, request(3L, 101L, Side.BUY, 99L, 1L)));
            writer.commit();
            awaitHandled(replayer, slot, 4L);
            assertThat(replayer.lastSequence(slot)).isEqualTo(4L);
            assertThat(replayer.service(slot).queryAdminOrders(0, 0L, 0, 0, 100).total())
                    .isZero();
        } finally {
            replayer.close();
            writer.close();
        }
    }

    @Test
    void replaysOrderStateIntoMatchingEngineBackupTestCase() throws Exception {
        Path walRoot = tempDir.resolve("wal-state");
        Map<Integer, OrderService.EngineSpec> specs = specs();
        int slot = slotOf(SYMBOL_BTC);
        InMemoryBackupAdminPort admin = new InMemoryBackupAdminPort();
        MessageWalWriter writer =
                new MessageWalWriter(walRoot, MessageWalKind.ORDER, slot, RECORDS_IN_FIRST_FILE);
        try {
            long seq = 1L;
            seq = appendNewOrder(writer, seq, 1L, 202L, Side.SELL, 100L, 5L, 11L);
            seq = appendFreezeAck(writer, seq, 1L, 1L, 202L, (byte) 0);
            seq = appendNewOrder(writer, seq, 2L, 101L, Side.BUY, 100L, 5L, 12L);
            seq = appendFreezeAck(writer, seq, 2L, 2L, 101L, (byte) 0);
            seq = appendNewOrder(writer, seq, 3L, 101L, Side.BUY, 99L, 4L, 13L);
            seq = appendFreezeAck(writer, seq, 3L, 3L, 101L, (byte) 0);
            seq = appendNewOrder(writer, seq, 4L, 101L, Side.BUY, 99L, 2L, 14L);
            seq = appendFreezeAck(writer, seq, 4L, 4L, 101L, (byte) 1);
            seq = appendNewOrder(writer, seq, 5L, 202L, Side.SELL, 105L, 1L, 15L);
            seq = appendFreezeAck(writer, seq, 5L, 5L, 202L, (byte) 0);
            writer.append(seq++, OrderIngressCodec.encodeCancel(16L, 5L, 202L, SYMBOL_BTC));
            seq = appendNewOrder(writer, seq, 6L, 101L, Side.BUY, 90L, 1L, 17L);
            writer.commit();
        } finally {
            writer.close();
        }
        rollToEmptyLatestFile(walRoot, slot, RECORDS_IN_FIRST_FILE);

        OrderBackupReplayer replayer =
                new OrderBackupReplayer(walRoot, SLOT_COUNT, specs, admin,
                        tempDir.resolve("backup"), 5_000_000L);
        try {
            assertThat(replayer.replayAvailable()).isEqualTo(12L);
            OrderService service = replayer.service(slot);
            OrderQueryResult active = service.queryAdminOrders(0, 0L, 0, 0, 100);
            assertThat(active.total()).isEqualTo(2);
            assertThat(active.orders()).extracting(OrderSummary::orderId)
                    .containsExactly(6L, 3L);
            assertThat(active.orders().get(0).status())
                    .isEqualTo(OrderStatus.FREEZE_PENDING.code());
            assertThat(active.orders().get(1).status())
                    .isEqualTo(OrderStatus.NEW.code());
            assertThat(service.pendingFreezeCount()).isEqualTo(1);

            OrderBookSnapshot book = service.depthSnapshot(SYMBOL_BTC, 10, 0L);
            assertThat(book).isNotNull();
            assertThat(book.asks()).isEmpty();
            assertThat(book.bids()).hasSize(1);
            assertThat(book.bids().get(0).price()).isEqualTo(99L);
            assertThat(book.bids().get(0).quantity()).isEqualTo(4L);
            assertThat(book.bids().get(0).orderCount()).isEqualTo(1);
        } finally {
            replayer.close();
        }
    }

    @Test
    void replaysMultiRecordOrderWalBatchFrames() throws Exception {
        Path walRoot = tempDir.resolve("wal-batches");
        Map<Integer, OrderService.EngineSpec> specs = specs();
        int slot = slotOf(SYMBOL_BTC);
        InMemoryBackupAdminPort admin = new InMemoryBackupAdminPort();
        try (MessageWalWriter writer =
                new MessageWalWriter(walRoot, MessageWalKind.ORDER, slot, 100)) {
            // insert lane 批次（2 条 newOrder）与 update lane 批次（2 条 freezeAck），
            // 两个批次各作为一个 WAL 文件帧写入，分别占用批次序列号 1、2。
            writer.appendBatch(1L, WalBatchRecord.TypeSource.ORDER_INSERT, List.of(
                    OrderIngressCodec.encodeNewOrder(
                            11L, request(1L, 202L, Side.SELL, 100L, 5L)),
                    OrderIngressCodec.encodeNewOrder(
                            12L, request(2L, 101L, Side.BUY, 100L, 5L))));
            writer.appendBatch(2L, WalBatchRecord.TypeSource.ORDER_UPDATE, List.of(
                    OrderIngressCodec.encodeFreezeAck(
                            1L, 1L, 202L, SYMBOL_BTC, (byte) 0, 0),
                    OrderIngressCodec.encodeFreezeAck(
                            2L, 2L, 101L, SYMBOL_BTC, (byte) 0, 0)));
            writer.commit();
        }
        rollToEmptyLatestFile(walRoot, slot, 1);

        OrderBackupReplayer replayer =
                new OrderBackupReplayer(walRoot, SLOT_COUNT, specs, admin,
                        tempDir.resolve("backup"), 5_000_000L);
        try {
            assertThat(replayer.replayAvailable()).isEqualTo(4L);
            assertThat(replayer.appliedRecords(slot)).isEqualTo(4L);
            assertThat(replayer.newOrderCount(slot)).isEqualTo(2L);
            assertThat(replayer.freezeAckCount(slot)).isEqualTo(2L);
            assertThat(replayer.lastSequence(slot)).isEqualTo(2L);
            assertThat(admin.findLatest(BackupModule.ORDER, slot).orElseThrow().walSequence())
                    .isEqualTo(2L);
            // 买单与卖单全部成交，回放后的活动委托为空
            assertThat(replayer.service(slot).queryAdminOrders(0, 0L, 0, 0, 100).total())
                    .isZero();
        } finally {
            replayer.close();
        }
    }

    private static void assertOrderState(OrderService service) {
        OrderQueryResult active = service.queryAdminOrders(0, 0L, 0, 0, 100);
        assertThat(active.total()).isEqualTo(2);
        assertThat(active.orders()).extracting(OrderSummary::orderId)
                .containsExactly(6L, 3L);
        assertThat(active.orders().get(0).status())
                .isEqualTo(OrderStatus.FREEZE_PENDING.code());
        assertThat(active.orders().get(1).status())
                .isEqualTo(OrderStatus.NEW.code());
        assertThat(service.pendingFreezeCount()).isEqualTo(1);
        OrderBookSnapshot book = service.depthSnapshot(SYMBOL_BTC, 10, 0L);
        assertThat(book).isNotNull();
        assertThat(book.asks()).isEmpty();
        assertThat(book.bids()).hasSize(1);
        assertThat(book.bids().get(0).price()).isEqualTo(99L);
        assertThat(book.bids().get(0).quantity()).isEqualTo(4L);
    }

    private static Map<Integer, OrderService.EngineSpec> specs() {
        Map<Integer, OrderService.EngineSpec> specs = new LinkedHashMap<>();
        specs.put(SYMBOL_BTC, new OrderService.EngineSpec(1_024, 1_024, 0, 1));
        return specs;
    }

    private static void writeTwelveRecordsAndRollLatestFile(Path walRoot, int slot)
            throws Exception {
        MessageWalWriter writer =
                new MessageWalWriter(walRoot, MessageWalKind.ORDER, slot,
                        RECORDS_IN_FIRST_FILE);
        try {
            long seq = 1L;
            seq = appendNewOrder(writer, seq, 1L, 202L, Side.SELL, 100L, 5L, 11L);
            seq = appendFreezeAck(writer, seq, 1L, 1L, 202L, (byte) 0);
            seq = appendNewOrder(writer, seq, 2L, 101L, Side.BUY, 100L, 5L, 12L);
            seq = appendFreezeAck(writer, seq, 2L, 2L, 101L, (byte) 0);
            seq = appendNewOrder(writer, seq, 3L, 101L, Side.BUY, 99L, 4L, 13L);
            seq = appendFreezeAck(writer, seq, 3L, 3L, 101L, (byte) 0);
            seq = appendNewOrder(writer, seq, 4L, 101L, Side.BUY, 99L, 2L, 14L);
            seq = appendFreezeAck(writer, seq, 4L, 4L, 101L, (byte) 1);
            seq = appendNewOrder(writer, seq, 5L, 202L, Side.SELL, 105L, 1L, 15L);
            seq = appendFreezeAck(writer, seq, 5L, 5L, 202L, (byte) 0);
            writer.append(seq++, OrderIngressCodec.encodeCancel(16L, 5L, 202L, SYMBOL_BTC));
            seq = appendNewOrder(writer, seq, 6L, 101L, Side.BUY, 90L, 1L, 17L);
            writer.commit();
            assertThat(seq).isEqualTo(13L);
        } finally {
            writer.close();
        }
        rollToEmptyLatestFile(walRoot, slot, RECORDS_IN_FIRST_FILE);
    }

    /** 重新打开 writer：首文件已满时会自动创建下一个空文件作为最新文件。 */
    private static void rollToEmptyLatestFile(Path walRoot, int slot, int messagesPerFile)
            throws Exception {
        try (MessageWalWriter ignored =
                new MessageWalWriter(walRoot, MessageWalKind.ORDER, slot, messagesPerFile)) {
            // 打开即滚动创建最新空文件
        }
    }

    private static OrderRequest request(
            long orderId, long userId, Side side, long price, long quantity) {
        return new OrderRequest(
                orderId, userId, SYMBOL_BTC, side.code(), (byte) 0,
                price, quantity, "c-" + orderId, 1_000L);
    }

    private static long appendNewOrder(
            MessageWalWriter writer, long seq, long orderId, long userId,
            Side side, long price, long quantity, long correlationId) {
        writer.append(seq, OrderIngressCodec.encodeNewOrder(
                correlationId, request(orderId, userId, side, price, quantity)));
        return seq + 1L;
    }

    private static long appendFreezeAck(
            MessageWalWriter writer, long seq, long orderId, long freezeId,
            long userId, byte result) {
        writer.append(seq, OrderIngressCodec.encodeFreezeAck(
                orderId, freezeId, userId, SYMBOL_BTC, result, 0));
        return seq + 1L;
    }

    private static int slotOf(int symbolId) {
        return Math.floorMod(symbolId, SLOT_COUNT);
    }

    private static void awaitHandled(
            OrderBackupReplayer replayer, int slot, long expected) throws Exception {
        long deadline = System.nanoTime() + 5_000_000_000L;
        while (replayer.handledCount(slot) < expected) {
            if (System.nanoTime() >= deadline) {
                throw new AssertionError(
                        "timeout waiting for backup replay handled=" + replayer.handledCount(slot));
            }
            Thread.sleep(5L);
        }
    }
}
