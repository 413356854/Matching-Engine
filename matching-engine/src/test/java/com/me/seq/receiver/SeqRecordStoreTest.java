package com.me.seq.receiver;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.me.seq.protocol.AeronWalOutput;
import com.me.seq.protocol.KafkaInputRef;
import com.me.seq.protocol.LinkType;
import com.me.seq.protocol.ModuleId;
import com.me.seq.protocol.RecordType;
import com.me.seq.protocol.WalRecord;
import com.me.seq.protocol.WalRecordCodec;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Set;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** 序列号模块持久化：link 水位落盘、重启后从日志重建。 */
class SeqRecordStoreTest {

    @TempDir
    Path dir;

    @Test
    void persistsAndRebuildsLinkWatermarks() throws Exception {
        try (SeqRecordStore store = new SeqRecordStore(dir,
                Set.of(ModuleId.ORDER, ModuleId.ACCOUNT))) {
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
            assertEquals(4, WalRecordCodec.decode(found).linkSeq());
        }

        try (SeqRecordStore reopened = new SeqRecordStore(dir,
                Set.of(ModuleId.ORDER, ModuleId.ACCOUNT))) {
            assertEquals(4, reopened.maxLinkSeq(ModuleId.ORDER, LinkType.FREEZE.id()));
            assertEquals(2, reopened.maxLinkSeq(ModuleId.ACCOUNT, LinkType.FREEZE_ACK.id()));
            assertEquals(2, reopened.readRaw(ModuleId.ORDER, 0, 1 << 20, 100)
                    .records().size());
            assertNotNull(reopened.lookup(ModuleId.ORDER, LinkType.FREEZE.id(), 3));
        }
    }

    @Test
    void splitsLogByOpSeqRange() throws Exception {
        long boundary = SeqRecordStore.OP_SEQ_PER_FILE;
        try (SeqRecordStore store = new SeqRecordStore(dir, Set.of(ModuleId.ORDER))) {
            // 一批记录跨段：99_999 / 100_000 落在第一段，100_001 落在第二段。
            assertEquals(3, store.appendBatch(List.of(
                    record(ModuleId.ORDER, LinkType.FREEZE, boundary - 1),
                    record(ModuleId.ORDER, LinkType.FREEZE, boundary),
                    record(ModuleId.ORDER, LinkType.FREEZE, boundary + 1))));
            assertEquals(3, store.forcePending());
        }
        assertTrue(Files.exists(dir.resolve("order-1-" + boundary + ".log")));
        assertTrue(Files.exists(dir.resolve(
                "order-" + (boundary + 1) + "-" + (boundary * 2) + ".log")));
        assertFalse(Files.exists(dir.resolve("order.log")));

        try (SeqRecordStore reopened = new SeqRecordStore(dir, Set.of(ModuleId.ORDER))) {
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
        }

        try (SeqRecordStore again = new SeqRecordStore(dir, Set.of(ModuleId.ORDER))) {
            assertEquals(4, again.readRaw(ModuleId.ORDER, 0, 1 << 20, 100)
                    .records().size());
            assertNotNull(again.lookup(ModuleId.ORDER, LinkType.FREEZE.id(), boundary + 1));
            assertNotNull(again.lookup(ModuleId.ORDER, LinkType.FREEZE.id(), boundary + 2));
        }
    }

    private static WalRecord record(ModuleId module, LinkType linkType, long linkSeq) {
        return new WalRecord(
                module.id(),
                RecordType.INPUT_APPLIED.id(),
                linkType.id(),
                0,
                linkSeq,
                linkSeq,
                0,
                new KafkaInputRef(1, 0, linkSeq),
                0,
                List.of(new AeronWalOutput(2004, linkSeq, 0, 1, new byte[]{1})));
    }
}
