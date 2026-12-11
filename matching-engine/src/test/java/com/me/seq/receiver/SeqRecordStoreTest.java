package com.me.seq.receiver;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.me.seq.protocol.AeronWalOutput;
import com.me.seq.protocol.KafkaInputRef;
import com.me.seq.protocol.LinkType;
import com.me.seq.protocol.ModuleId;
import com.me.seq.protocol.OrderIndexPage;
import com.me.seq.protocol.OrderWalIndexEntry;
import com.me.seq.protocol.PeerInputRef;
import com.me.seq.protocol.RawWalRecord;
import com.me.seq.protocol.RecordType;
import com.me.seq.protocol.WalRecord;
import com.me.seq.protocol.WalRecordCodec;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.LockSupport;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** 序列号模块持久化：接收方目录 / 链路文件、日志序号、重启恢复。 */
class SeqRecordStoreTest {

    @TempDir
    Path dir;

    @Test
    void persistsAndRebuildsLinkWatermarks() throws Exception {
        try (SeqRecordStore store = new SeqRecordStore(dir)) {
            assertEquals(3, store.appendBatch(List.of(
                    record(ModuleId.ORDER, LinkType.FREEZE, 3),
                    record(ModuleId.ORDER, LinkType.FREEZE, 4),
                    record(ModuleId.ACCOUNT, LinkType.FREEZE_ACK, 2))));
            // 写入页缓存即推进链路水位；索引 / 读取仍要等刷盘。
            assertEquals(4, store.maxLinkSeq(ModuleId.ORDER, LinkType.FREEZE.id()));
            assertEquals(2, store.maxLinkSeq(ModuleId.ACCOUNT, LinkType.FREEZE_ACK.id()));
            assertEquals(0, store.maxOpSeq(ModuleId.ORDER));
            assertTrue(store.readRaw(ModuleId.ORDER, 0, 1 << 20, 100).records().isEmpty());
            assertNull(store.lookup(ModuleId.ORDER, LinkType.FREEZE.id(), 4));
            assertEquals(2, store.accountLogSeq());
            assertEquals(1, store.orderLogSeq());

            assertEquals(3, store.forcePending());
            assertEquals(0, store.forcePending());
            assertEquals(4, store.maxLinkSeq(ModuleId.ORDER, LinkType.FREEZE.id()));
            assertEquals(2, store.maxLinkSeq(ModuleId.ACCOUNT, LinkType.FREEZE_ACK.id()));
            assertEquals(4, store.maxOpSeq(ModuleId.ORDER));

            SeqRecordStore.ReadResult all = store.readRaw(ModuleId.ORDER, 0,
                    1 << 20, 100);
            assertEquals(2, all.records().size());
            assertFalse(all.hasMore());
            SeqRecordStore.ReadResult first = store.readRaw(ModuleId.ORDER, 0,
                    1 << 20, 1);
            assertEquals(1, first.records().size());
            assertTrue(first.hasMore());

            byte[] found = store.lookup(ModuleId.ORDER, LinkType.FREEZE.id(), 4);
            assertNotNull(found);
            WalRecord decoded = WalRecordCodec.decode(found);
            assertEquals(4, decoded.linkSeq());
            // 记录按落盘顺序带上 accountLogSeq。
            assertEquals(2, decoded.logSeq());

            assertTrue(Files.exists(dir.resolve("account/order-freeze-1-1000.log")));
            assertTrue(Files.exists(dir.resolve("order/account-freeze-ack-1-1000.log")));
            assertFalse(Files.exists(dir.resolve("order-1-1000.log")));
        }

        try (SeqRecordStore reopened = new SeqRecordStore(dir)) {
            assertEquals(4, reopened.maxLinkSeq(ModuleId.ORDER, LinkType.FREEZE.id()));
            assertEquals(2, reopened.maxLinkSeq(ModuleId.ACCOUNT, LinkType.FREEZE_ACK.id()));
            assertEquals(4, reopened.maxOpSeq(ModuleId.ORDER));
            assertEquals(2, reopened.accountLogSeq());
            assertEquals(1, reopened.orderLogSeq());
            assertEquals(2, reopened.readRaw(ModuleId.ORDER, 0, 1 << 20, 100)
                    .records().size());
            assertNotNull(reopened.lookup(ModuleId.ORDER, LinkType.FREEZE.id(), 3));
        }
    }

    @Test
    void assignsRecipientLogSeqAcrossLinks() throws Exception {
        try (SeqRecordStore store = new SeqRecordStore(dir)) {
            assertEquals(4, store.appendBatch(List.of(
                    record(ModuleId.ORDER, LinkType.FREEZE, 1),
                    record(ModuleId.ORDER, LinkType.SETTLE, 1),
                    record(ModuleId.ACCOUNT, LinkType.FREEZE_ACK, 1),
                    record(ModuleId.ADMIN, LinkType.DEPOSIT, 1))));
            assertEquals(4, store.forcePending());

            assertEquals(3, store.accountLogSeq());
            assertEquals(1, store.orderLogSeq());
            assertEquals(1, logSeqOf(store, ModuleId.ORDER, LinkType.FREEZE, 1));
            assertEquals(2, logSeqOf(store, ModuleId.ORDER, LinkType.SETTLE, 1));
            assertEquals(3, logSeqOf(store, ModuleId.ADMIN, LinkType.DEPOSIT, 1));
            assertEquals(1, logSeqOf(store, ModuleId.ACCOUNT, LinkType.FREEZE_ACK, 1));

            // readRaw(module) 用目录 logSeq 还原跨链路的写入顺序。
            List<byte[]> orderRecords = store.readRaw(ModuleId.ORDER, 0, 1 << 20, 100)
                    .records();
            assertEquals(2, orderRecords.size());
            assertEquals(LinkType.FREEZE.id(), WalRecordCodec.decode(orderRecords.get(0)).linkType());
            assertEquals(LinkType.SETTLE.id(), WalRecordCodec.decode(orderRecords.get(1)).linkType());

            assertTrue(Files.exists(dir.resolve("account/admin-deposit-1-1000.log")));
            assertTrue(Files.exists(dir.resolve("account/order-settle-1-1000.log")));
            assertTrue(Files.exists(dir.resolve("order/account-freeze-ack-1-1000.log")));
        }

        try (SeqRecordStore reopened = new SeqRecordStore(dir)) {
            assertEquals(3, reopened.accountLogSeq());
            assertEquals(1, reopened.orderLogSeq());
            assertEquals(1, reopened.appendBatch(List.of(
                    record(ModuleId.ORDER, LinkType.FREEZE, 2))));
            assertEquals(1, reopened.forcePending());
            assertEquals(4, reopened.accountLogSeq());
            assertEquals(4, logSeqOf(reopened, ModuleId.ORDER, LinkType.FREEZE, 2));
        }
    }

    @Test
    void ordersNoOutputInputsGoToOrderIndexInsteadOfInputLog() throws Exception {
        WalRecord journal = new WalRecord(ModuleId.ORDER.id(), RecordType.INPUT_APPLIED.id(),
                0, 1, 0, 0,
                new PeerInputRef(ModuleId.ACCOUNT.id(), LinkType.FREEZE_ACK.id(), 5, 0, 1),
                List.of());
        WalRecord depositAck = new WalRecord(ModuleId.ACCOUNT.id(), RecordType.INPUT_APPLIED.id(),
                LinkType.DEPOSIT_ACK.id(), 1, 1, 0, new KafkaInputRef(1, 0, 1),
                List.of(new AeronWalOutput(2003, 1, 0, 1, new byte[]{1})));

        try (SeqRecordStore store = new SeqRecordStore(dir)) {
            // ORDER linkType=0 的输入只写 order/order-opseq-* 索引；
            // DEPOSIT_ACK 没有归属目录，仍然跳过。两者都不占用目录 logSeq。
            assertEquals(0, store.appendBatch(List.of(journal, depositAck)));
            assertEquals(0, store.forcePending());
            assertEquals(1, store.maxOpSeq(ModuleId.ORDER));
            assertEquals(0, store.accountLogSeq());
            assertEquals(0, store.orderLogSeq());
            assertFalse(Files.exists(dir.resolve("opseq/order-input-1-1000.log")));
            assertTrue(Files.exists(dir.resolve("order/order-opseq-1-1000.log")));
            assertTrue(store.readRaw(ModuleId.ORDER, 1, 1 << 20, 100).records().isEmpty());

            OrderIndexPage page = store.readOrderIndex(1, 1 << 20, 100);
            assertEquals(1, page.entries().size());
            OrderWalIndexEntry entry = page.entries().get(0);
            assertEquals(1, entry.opSeq());
            assertEquals(OrderWalIndexEntry.LINK_FREEZE_ACK, entry.linkType());
            assertEquals(5, entry.linkSeq());
            assertFalse(entry.done());
            assertFalse(page.hasMore());

            // 链路记录照常落盘，logSeq 从 1 开始。
            assertEquals(1, store.appendBatch(List.of(
                    record(ModuleId.ORDER, LinkType.FREEZE, 9))));
            assertEquals(1, store.forcePending());
            assertEquals(1, store.accountLogSeq());
            assertNotNull(store.lookup(ModuleId.ORDER, LinkType.FREEZE.id(), 9));
            assertEquals(1, store.readRaw(ModuleId.ORDER, 1, 1 << 20, 100)
                    .records().size());
        }

        assertTrue(hasLogFiles(dir.resolve("account")));
        assertFalse(hasLinkFiles(dir.resolve("order")));

        try (SeqRecordStore reopened = new SeqRecordStore(dir)) {
            assertEquals(9, reopened.maxOpSeq(ModuleId.ORDER));
            assertEquals(1, reopened.accountLogSeq());
            assertEquals(1, reopened.readRaw(ModuleId.ORDER, 1, 1 << 20, 100)
                    .records().size());
            // 索引恢复：opSeq 1 的 journal + opSeq 9 的命令都在。
            OrderIndexPage page = reopened.readOrderIndex(1, 1 << 20, 100);
            assertEquals(2, page.entries().size());
            // 重启后新记录不能复用已有 logSeq。
            assertEquals(1, reopened.appendBatch(List.of(
                    record(ModuleId.ORDER, LinkType.FREEZE, 10))));
            assertEquals(1, reopened.forcePending());
            assertEquals(2, reopened.accountLogSeq());
        }
    }

    @Test
    void orderIndexGroupsJournalAndCompletionRecords() throws Exception {
        WalRecord journal = new WalRecord(ModuleId.ORDER.id(), RecordType.INPUT_APPLIED.id(),
                0, 1, 0, 0,
                new PeerInputRef(ModuleId.ACCOUNT.id(), LinkType.FREEZE_ACK.id(), 5, 0, 1),
                List.of());
        WalRecord completion = new WalRecord(ModuleId.ORDER.id(), RecordType.INPUT_APPLIED.id(),
                LinkType.SETTLE.id(), 1, 3, 0,
                new PeerInputRef(ModuleId.ACCOUNT.id(), LinkType.FREEZE_ACK.id(), 5, 0, 1),
                List.of(new AeronWalOutput(2004, 3, 0, 1, new byte[]{1})));

        try (SeqRecordStore store = new SeqRecordStore(dir)) {
            assertEquals(1, store.appendBatch(List.of(journal, completion)));
            assertEquals(1, store.forcePending());

            // maxRecords=1 也不能把同一 opSeq 的 journal + 完成记录拆开。
            OrderIndexPage page = store.readOrderIndex(1, 1 << 20, 1);
            assertEquals(2, page.entries().size());
            assertFalse(page.hasMore());
            assertEquals(OrderWalIndexEntry.LINK_FREEZE_ACK,
                    page.entries().get(0).linkType());
            assertEquals(OrderWalIndexEntry.LINK_FREEZE_ACK_DONE,
                    page.entries().get(1).linkType());
            assertEquals(5, page.entries().get(0).linkSeq());
            assertFalse(page.entries().get(0).done());
            assertTrue(page.entries().get(1).done());
            assertTrue(Files.exists(dir.resolve("account/order-settle-1-1000.log")));
        }
    }

    @Test
    void orderIndexReadStopsWhenPageIsFullAndResumesAtLastOpSeq() throws Exception {
        try (SeqRecordStore store = new SeqRecordStore(dir)) {
            // 2500 个 opSeq 跨 3 个段；opSeq 100 有 journal + 完成两行，验证组不拆页。
            List<WalRecord> records = new ArrayList<>();
            for (int opSeq = 1; opSeq <= 2_500; opSeq++) {
                records.add(orderJournal(opSeq));
                if (opSeq == 100) {
                    records.add(orderJournal(opSeq));
                }
            }
            assertEquals(0, store.appendBatch(records));

            // 第一页在 100 组（2 行）后满：101 行、停到 opSeq 100。
            OrderIndexPage first = store.readOrderIndex(1, 1 << 20, 100);
            assertEquals(101, first.entries().size());
            assertEquals(100, first.lastOpSeq());
            assertTrue(first.hasMore());
            int doubleRows = 0;
            for (OrderWalIndexEntry entry : first.entries()) {
                if (entry.opSeq() == 100) {
                    doubleRows++;
                }
            }
            assertEquals(2, doubleRows);

            // 第二页从 lastOpSeq + 1 继续，只读需要的段（段内排序后按 opSeq 输出）。
            OrderIndexPage second = store.readOrderIndex(first.lastOpSeq() + 1,
                    1 << 20, 100);
            assertEquals(101, second.entries().get(0).opSeq());
            assertEquals(200, second.lastOpSeq());
            assertTrue(second.hasMore());

            // 逐页读完：2501 行 / 25 页，页内 opSeq 单调，最后一页 hasMore=false。
            List<OrderWalIndexEntry> all = new ArrayList<>();
            int pages = 0;
            long cursor = 1;
            while (true) {
                OrderIndexPage page = store.readOrderIndex(cursor, 1 << 20, 100);
                assertFalse(page.entries().isEmpty());
                // 页满后即停：最多超出限额一个整组，不会一次返回多页数据。
                assertTrue(page.entries().size() <= 101);
                all.addAll(page.entries());
                pages++;
                for (int index = 1; index < page.entries().size(); index++) {
                    assertTrue(page.entries().get(index - 1).opSeq()
                            <= page.entries().get(index).opSeq());
                }
                if (!page.hasMore()) {
                    break;
                }
                cursor = page.lastOpSeq() + 1;
            }
            assertEquals(2_501, all.size());
            assertEquals(25, pages);
            assertEquals(2_500, all.get(all.size() - 1).opSeq());
        }
    }

    private static WalRecord orderJournal(long opSeq) {
        return new WalRecord(ModuleId.ORDER.id(), RecordType.INPUT_APPLIED.id(), 0,
                opSeq, 0, 0,
                new PeerInputRef(ModuleId.ACCOUNT.id(), LinkType.FREEZE_ACK.id(),
                        opSeq, 0, 1),
                List.of());
    }

    @Test
    void orderIndexRecoveryTruncatesTornTail() throws Exception {
        Path file = dir.resolve("order/order-opseq-1-1000.log");
        try (SeqRecordStore store = new SeqRecordStore(dir)) {
            assertEquals(0, store.appendBatch(List.of(
                    orderJournal(1), orderJournal(2), orderJournal(3))));
            store.forcePending();
            assertEquals(3, store.maxOpSeq(ModuleId.ORDER));
        }
        long validSize = 3L * OrderWalIndexEntry.ENTRY_BYTES;
        assertEquals(validSize, Files.size(file));

        // 半条记录：启动扫描截断回最后一个完整条目。
        Files.write(file, new byte[17], StandardOpenOption.APPEND);
        try (SeqRecordStore reopened = new SeqRecordStore(dir)) {
            assertEquals(3, reopened.readOrderIndex(1, 1 << 20, 100).entries().size());
            assertEquals(3, reopened.maxOpSeq(ModuleId.ORDER));
        }
        assertEquals(validSize, Files.size(file));

        // 完整 48B 但 magic 损坏：同样截断到损坏条目前。
        Files.write(file, new byte[OrderWalIndexEntry.ENTRY_BYTES],
                StandardOpenOption.APPEND);
        try (SeqRecordStore reopened = new SeqRecordStore(dir)) {
            assertEquals(3, reopened.readOrderIndex(1, 1 << 20, 100).entries().size());
            assertEquals(3, reopened.maxOpSeq(ModuleId.ORDER));
        }
        assertEquals(validSize, Files.size(file));
    }

    @Test
    void splitsLogByRecvSeqRange() throws Exception {
        long boundary = SeqRecordStore.RECV_SEQ_PER_FILE;
        try (SeqRecordStore store = new SeqRecordStore(dir)) {
            // 一批记录跨段：999 / 1000 落在第一段，1001 落在第二段。
            assertEquals(3, store.appendBatch(List.of(
                    record(ModuleId.ORDER, LinkType.FREEZE, boundary - 1),
                    record(ModuleId.ORDER, LinkType.FREEZE, boundary),
                    record(ModuleId.ORDER, LinkType.FREEZE, boundary + 1))));
            assertEquals(3, store.forcePending());
        }
        assertTrue(Files.exists(dir.resolve("account/order-freeze-1-" + boundary + ".log")));
        assertTrue(Files.exists(dir.resolve(
                "account/order-freeze-" + (boundary + 1) + "-" + (boundary * 2) + ".log")));

        try (SeqRecordStore reopened = new SeqRecordStore(dir)) {
            assertEquals(boundary + 1, reopened.maxOpSeq(ModuleId.ORDER));
            assertEquals(boundary + 1,
                    reopened.maxLinkSeq(ModuleId.ORDER, LinkType.FREEZE.id()));
            SeqRecordStore.ReadResult all = reopened.readRaw(ModuleId.ORDER, 0,
                    1 << 20, 100);
            assertEquals(3, all.records().size());
            assertFalse(all.hasMore());
            assertNotNull(reopened.lookup(ModuleId.ORDER, LinkType.FREEZE.id(), boundary - 1));
            assertNotNull(reopened.lookup(ModuleId.ORDER, LinkType.FREEZE.id(), boundary + 1));

            // 重启后继续追加到已有分段：接在段内已有记录之后，不覆盖。
            assertEquals(1, reopened.appendBatch(List.of(
                    record(ModuleId.ORDER, LinkType.FREEZE, boundary + 2))));
            assertEquals(1, reopened.forcePending());
            assertEquals(4, reopened.accountLogSeq());
        }

        try (SeqRecordStore again = new SeqRecordStore(dir)) {
            assertEquals(4, again.readRaw(ModuleId.ORDER, 0, 1 << 20, 100)
                    .records().size());
            assertNotNull(again.lookup(ModuleId.ORDER, LinkType.FREEZE.id(), boundary + 1));
            assertNotNull(again.lookup(ModuleId.ORDER, LinkType.FREEZE.id(), boundary + 2));
            assertEquals(4, again.accountLogSeq());
        }
    }

    @Test
    void readsByLogSeqWhenRecordsShareOpSeq() throws Exception {
        WalRecord applyOrder = new WalRecord(ModuleId.ACCOUNT.id(), RecordType.APPLY_ORDER.id(), LinkType.ACCOUNT_APPLIED.id(), 7, 7, 0, new PeerInputRef(ModuleId.ORDER.id(), LinkType.FREEZE.id(), 5, 0, 1), List.of());
        WalRecord ack = new WalRecord(ModuleId.ACCOUNT.id(), RecordType.INPUT_APPLIED.id(), LinkType.FREEZE_ACK.id(), 7, 5, 0, new KafkaInputRef(1, 0, 5), List.of(new AeronWalOutput(2003, 5, 0, 1, new byte[]{1})));

        try (SeqRecordStore store = new SeqRecordStore(dir)) {
            assertEquals(2, store.appendBatch(List.of(applyOrder, ack)));
            assertEquals(2, store.forcePending());

            SeqRecordStore.ReadResult first = store.readRawByLogSeq(
                    ModuleId.ACCOUNT, 0, 1 << 20, 1);
            assertEquals(1, first.records().size());
            assertTrue(first.hasMore());
            WalRecord firstDecoded = WalRecordCodec.decode(first.records().get(0));
            assertEquals(RecordType.APPLY_ORDER.id(), firstDecoded.recordType());
            assertEquals(7, firstDecoded.opSeq());
            assertEquals(1, firstDecoded.logSeq());

            // 同 opSeq 的第二条记录不能被 opSeq + 1 的游标跳过。
            SeqRecordStore.ReadResult second = store.readRawByLogSeq(
                    ModuleId.ACCOUNT, 2, 1 << 20, 1);
            assertEquals(1, second.records().size());
            assertFalse(second.hasMore());
            WalRecord secondDecoded = WalRecordCodec.decode(second.records().get(0));
            assertEquals(RecordType.INPUT_APPLIED.id(), secondDecoded.recordType());
            assertEquals(7, secondDecoded.opSeq());
            assertEquals(2, secondDecoded.logSeq());

            assertTrue(store.readRawByLogSeq(ModuleId.ACCOUNT, 3, 1 << 20, 1)
                    .records().isEmpty());
            assertTrue(Files.exists(
                    dir.resolve("order/account-account-applied-1-1000.log")));
        }

        try (SeqRecordStore reopened = new SeqRecordStore(dir)) {
            assertEquals(2, reopened.readRawByLogSeq(ModuleId.ACCOUNT, 0, 1 << 20, 100)
                    .records().size());
        }
    }

    @Test
    void readsByOpSeqOrderAndKeepsSameOpSeqGroupTogether() throws Exception {
        WalRecord applyOrder = new WalRecord(ModuleId.ACCOUNT.id(), RecordType.APPLY_ORDER.id(), LinkType.ACCOUNT_APPLIED.id(), 7, 7, 0, new PeerInputRef(ModuleId.ORDER.id(), LinkType.FREEZE.id(), 5, 0, 1), List.of());
        WalRecord ack = new WalRecord(ModuleId.ACCOUNT.id(), RecordType.INPUT_APPLIED.id(), LinkType.FREEZE_ACK.id(), 7, 5, 0, new KafkaInputRef(1, 0, 5), List.of(new AeronWalOutput(2003, 5, 0, 1, new byte[]{1})));
        WalRecord next = new WalRecord(ModuleId.ACCOUNT.id(), RecordType.APPLY_ORDER.id(), LinkType.ACCOUNT_APPLIED.id(), 8, 8, 0, new PeerInputRef(ModuleId.ORDER.id(), LinkType.FREEZE.id(), 6, 0, 1), List.of());

        try (SeqRecordStore store = new SeqRecordStore(dir)) {
            assertEquals(3, store.appendBatch(List.of(applyOrder, ack, next)));
            assertEquals(3, store.forcePending());

            // maxRecords=1 也必须把 opSeq=7 的 journal + ack 一起返回。
            SeqRecordStore.ReadResult first = store.readRaw(
                    ModuleId.ACCOUNT, 7, 1 << 20, 1);
            assertEquals(2, first.records().size());
            assertTrue(first.hasMore());
            assertEquals(7, WalRecordCodec.decode(first.records().get(0)).opSeq());
            assertEquals(RecordType.APPLY_ORDER.id(),
                    WalRecordCodec.decode(first.records().get(0)).recordType());
            assertEquals(RecordType.INPUT_APPLIED.id(),
                    WalRecordCodec.decode(first.records().get(1)).recordType());

            SeqRecordStore.ReadResult second = store.readRaw(
                    ModuleId.ACCOUNT, 8, 1 << 20, 1);
            assertEquals(1, second.records().size());
            assertFalse(second.hasMore());
            assertEquals(8, WalRecordCodec.decode(second.records().get(0)).opSeq());
        }
    }

    @Test
    void readsLinkRangeByLinkSeqSegment() throws Exception {
        try (SeqRecordStore store = new SeqRecordStore(dir)) {
            assertEquals(3, store.appendBatch(List.of(
                    record(ModuleId.ORDER, LinkType.FREEZE, 5),
                    record(ModuleId.ORDER, LinkType.FREEZE, 1_500),
                    record(ModuleId.ORDER, LinkType.FREEZE, 2_500))));
            assertEquals(3, store.forcePending());

            // 只读覆盖 [1400, 1600] 的 order-freeze-1001-2000.log。
            SeqRecordStore.ReadResult range = store.readByLinkSeq(
                    ModuleId.ORDER, LinkType.FREEZE.id(), 1_400, 1_600, 1 << 20, 100);
            assertEquals(1, range.records().size());
            assertEquals(1_500, WalRecordCodec.decode(range.records().get(0)).linkSeq());

            // 跨段区间按 linkSeq 升序返回。
            SeqRecordStore.ReadResult crossed = store.readByLinkSeq(
                    ModuleId.ORDER, LinkType.FREEZE.id(), 5, 2_500, 1 << 20, 100);
            assertEquals(3, crossed.records().size());
            assertEquals(5, WalRecordCodec.decode(crossed.records().get(0)).linkSeq());
            assertEquals(2_500, WalRecordCodec.decode(crossed.records().get(2)).linkSeq());

            // 发送方不匹配 / 非法区间返回空。
            assertTrue(store.readByLinkSeq(ModuleId.ACCOUNT, LinkType.FREEZE.id(),
                    1, 2_500, 1 << 20, 100).records().isEmpty());
            assertTrue(store.readByLinkSeq(ModuleId.ORDER, LinkType.FREEZE.id(),
                    10, 5, 1 << 20, 100).records().isEmpty());
            assertTrue(Files.exists(
                    dir.resolve("account/order-freeze-1001-2000.log")));
        }
    }

    @Test
    void appendsRecordLargerThanInitialEncodeBuffer() throws Exception {
        byte[] payload = new byte[100_000];
        for (int i = 0; i < payload.length; i++) {
            payload[i] = (byte) i;
        }
        WalRecord large = new WalRecord(ModuleId.ORDER.id(), RecordType.INPUT_APPLIED.id(), LinkType.FREEZE.id(), 1, 1, 0, new KafkaInputRef(1, 0, 1), List.of(new AeronWalOutput(2004, 1, 0, 1, payload)));

        try (SeqRecordStore store = new SeqRecordStore(dir)) {
            assertEquals(1, store.appendBatch(List.of(large)));
            assertEquals(1, store.forcePending());
            byte[] found = store.lookup(ModuleId.ORDER, LinkType.FREEZE.id(), 1);
            assertNotNull(found);
            WalRecord decoded = WalRecordCodec.decode(found);
            assertArrayEquals(payload,
                    ((AeronWalOutput) decoded.outputs().get(0)).payload());
        }
    }

    @Test
    void ignoresLegacyRootFiles() throws Exception {
        Files.writeString(dir.resolve("order-1-1000.log"), "legacy");
        Files.writeString(dir.resolve("account.log"), "legacy");

        try (SeqRecordStore store = new SeqRecordStore(dir)) {
            assertEquals(0, store.maxLinkSeq(ModuleId.ORDER, LinkType.FREEZE.id()));
            assertEquals(0, store.accountLogSeq());
            assertEquals(1, store.appendBatch(List.of(
                    record(ModuleId.ORDER, LinkType.FREEZE, 1))));
            assertEquals(1, store.forcePending());
            assertEquals(1, store.accountLogSeq());
            assertNotNull(store.lookup(ModuleId.ORDER, LinkType.FREEZE.id(), 1));
        }
        assertTrue(Files.exists(dir.resolve("account/order-freeze-1-1000.log")));
    }

    @Test
    void flushesOnFlusherThreadWhileAppending() throws Exception {
        // 跨 3 个链路分段（1000 / 2000），覆盖「切段与 force 并发」这条新路径。
        int total = 2_500;
        AtomicReference<Throwable> failure = new AtomicReference<>();
        try (SeqRecordStore store = new SeqRecordStore(dir)) {
            // 用停止标志而不是 interrupt() 收尾：interrupt 落在 FileChannel.force()
            // 上会按 NIO 语义关闭通道并抛 ClosedByInterruptException，与刷盘本身无关。
            AtomicBoolean stop = new AtomicBoolean();
            Thread flusher = new Thread(() -> {
                while (!stop.get()) {
                    try {
                        store.forcePending();
                    } catch (Throwable t) {
                        failure.set(t);
                        return;
                    }
                    LockSupport.parkNanos(200_000);
                }
            }, "test-wal-flusher");
            flusher.start();
            try {
                for (int linkSeq = 1; linkSeq <= total; linkSeq++) {
                    assertEquals(1, store.appendBatch(List.of(
                            record(ModuleId.ORDER, LinkType.FREEZE, linkSeq))));
                }
            } finally {
                stop.set(true);
                LockSupport.unpark(flusher);
                flusher.join(5000);
            }
            assertNull(failure.get(), () -> "flusher failed: " + failure.get());
            store.forcePending();
            assertEquals(total, store.maxLinkSeq(ModuleId.ORDER, LinkType.FREEZE.id()));
            assertEquals(total, store.readRaw(ModuleId.ORDER, 0, 4 << 20, total)
                    .records().size());
            for (int linkSeq = 1; linkSeq <= total; linkSeq++) {
                assertNotNull(store.lookup(ModuleId.ORDER, LinkType.FREEZE.id(), linkSeq));
            }
        }
        try (SeqRecordStore reopened = new SeqRecordStore(dir)) {
            assertEquals(total, reopened.maxLinkSeq(ModuleId.ORDER, LinkType.FREEZE.id()));
            assertEquals(total, reopened.readRaw(ModuleId.ORDER, 0, 4 << 20, total)
                    .records().size());
        }
    }

    @Test
    void appendsReceivedRawFrameWithoutReencoding() throws Exception {
        WalRecord record = record(ModuleId.ORDER, LinkType.FREEZE, 7);
        RawWalRecord raw = RawWalRecord.of(record);

        try (SeqRecordStore store = new SeqRecordStore(dir)) {
            assertEquals(1, store.appendRawBatch(List.of(raw)));
            // assignLogSeq 在原 frame 上 patch logSeq + CRC。
            assertEquals(1, raw.logSeq());
            assertEquals(1, store.forcePending());

            byte[] found = store.lookup(ModuleId.ORDER, LinkType.FREEZE.id(), 7);
            assertNotNull(found);
            WalRecord decoded = WalRecordCodec.decode(found);
            assertEquals(7, decoded.linkSeq());
            assertEquals(record.opSeq(), decoded.opSeq());
            assertEquals(record.recordType(), decoded.recordType());
            assertEquals(record.inputRef(), decoded.inputRef());
            assertEquals(record.outputs(), decoded.outputs());
            assertEquals(1, decoded.logSeq());
        }
    }

    @Test
    void rollsSegmentAndLetsFlusherCloseRetiredChannel() throws Exception {
        try (SeqRecordStore store = new SeqRecordStore(dir)) {
            List<RawWalRecord> raw = new ArrayList<>();
            for (int linkSeq = 1; linkSeq <= 1_001; linkSeq++) {
                raw.add(RawWalRecord.of(record(ModuleId.ORDER, LinkType.FREEZE, linkSeq)));
            }
            // 1000 条写满第一段，第 1001 条切到第二段；切段本身不 force/close。
            assertEquals(1_001, store.appendRawBatch(raw));
            assertEquals(1_001, store.forcePending());
            assertTrue(Files.exists(dir.resolve("account/order-freeze-1-1000.log")));
            assertTrue(Files.exists(dir.resolve("account/order-freeze-1001-2000.log")));
            assertNotNull(store.lookup(ModuleId.ORDER, LinkType.FREEZE.id(), 1));
            assertNotNull(store.lookup(ModuleId.ORDER, LinkType.FREEZE.id(), 1_001));
        }
        try (SeqRecordStore reopened = new SeqRecordStore(dir)) {
            assertEquals(1_001, reopened.maxLinkSeq(ModuleId.ORDER, LinkType.FREEZE.id()));
            assertNotNull(reopened.lookup(ModuleId.ORDER, LinkType.FREEZE.id(), 1));
            assertNotNull(reopened.lookup(ModuleId.ORDER, LinkType.FREEZE.id(), 1_001));
        }
    }

    private static long logSeqOf(SeqRecordStore store, ModuleId module, LinkType linkType,
                                 long linkSeq) {
        byte[] bytes = store.lookup(module, linkType.id(), linkSeq);
        assertNotNull(bytes);
        return WalRecordCodec.decode(bytes).logSeq();
    }

    private static boolean hasLogFiles(Path folder) throws Exception {
        if (!Files.isDirectory(folder)) {
            return false;
        }
        try (Stream<Path> stream = Files.list(folder)) {
            return stream.anyMatch(path -> path.getFileName().toString().endsWith(".log"));
        }
    }

    /** order/ 下除 order-opseq-* 索引外是否还有链路文件。 */
    private static boolean hasLinkFiles(Path folder) throws Exception {
        if (!Files.isDirectory(folder)) {
            return false;
        }
        try (Stream<Path> stream = Files.list(folder)) {
            return stream.anyMatch(path -> {
                String name = path.getFileName().toString();
                return name.endsWith(".log") && !name.startsWith("order-opseq-");
            });
        }
    }

    private static WalRecord record(ModuleId module, LinkType linkType, long linkSeq) {
        return new WalRecord(module.id(), RecordType.INPUT_APPLIED.id(), linkType.id(), linkSeq, linkSeq, 0, new KafkaInputRef(1, 0, linkSeq), List.of(new AeronWalOutput(2004, linkSeq, 0, 1, new byte[]{1})));
    }
}
