package com.me.seq.server;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.me.seq.protocol.AeronWalOutput;
import com.me.seq.protocol.KafkaInputRef;
import com.me.seq.protocol.KafkaWalOutput;
import com.me.seq.protocol.LinkType;
import com.me.seq.protocol.ModuleId;
import com.me.seq.protocol.RecordType;
import com.me.seq.protocol.Status;
import com.me.seq.protocol.WalRecord;
import com.me.seq.protocol.WalRecordCodec;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.List;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class ModuleWalTest {

    private static final WalConfig CONFIG =
            new WalConfig(3, 1 << 20, 0, 0, 1024, true);

    @Test
    void appendsReadsDuplicatesAndLookups(@TempDir Path dir) throws Exception {
        try (ModuleWal wal = new ModuleWal(ModuleId.ORDER, dir, CONFIG)) {
            for (int i = 1; i <= 10; i++) {
                AppendResult result = append(wal, kafkaRecord(i, "v" + i));
                assertEquals(Status.OK, result.status());
                assertEquals(i, result.durableOpSeq());
            }

            List<byte[]> tail = wal.readRaw(3, 1 << 20, 100);
            assertEquals(8, tail.size());
            assertEquals(3, WalRecordCodec.decode(tail.get(0)).opSeq());
            assertEquals(10, WalRecordCodec.decode(tail.get(7)).opSeq());

            AppendResult duplicate = append(wal, kafkaRecord(10, "v10"));
            assertEquals(Status.DUPLICATE, duplicate.status());

            AppendResult mismatch = append(wal, kafkaRecord(10, "different"));
            assertEquals(Status.CONTENT_MISMATCH, mismatch.status());

            assertEquals(Status.OUT_OF_ORDER, append(wal, kafkaRecord(12, "v12")).status());
            assertEquals(Status.OK, append(wal, kafkaRecord(11, "v11")).status());

            assertEquals(Status.OK, append(wal, aeronRecord(12, 5)).status());
            WalRecord found = wal.lookup(LinkType.FREEZE.id(), 5);
            assertNotNull(found);
            assertEquals(12, found.opSeq());
            assertNull(wal.lookup(LinkType.FREEZE.id(), 999));
        }
    }

    @Test
    void recoversAndTruncatesSegments(@TempDir Path dir) throws Exception {
        try (ModuleWal wal = new ModuleWal(ModuleId.ORDER, dir, CONFIG)) {
            for (int i = 1; i <= 12; i++) {
                assertEquals(Status.OK, append(wal, kafkaRecord(i, "v" + i)).status());
            }
            assertEquals(12, wal.lastOpSeq());
        }

        try (ModuleWal wal = new ModuleWal(ModuleId.ORDER, dir, CONFIG)) {
            assertEquals(12, wal.lastOpSeq());
            assertEquals(12, wal.durableOpSeq());
            assertEquals(Status.DUPLICATE, append(wal, kafkaRecord(12, "v12")).status());
            assertEquals(3, wal.truncate(9));
            assertEquals(3, wal.readRaw(1, 1 << 20, 100).size());
            assertNull(wal.readRecord(1));
            assertEquals(10, WalRecordCodec.decode(wal.readRaw(1, 1 << 20, 1).get(0)).opSeq());
        }
    }

    @Test
    void truncatesTornTailOnRecovery(@TempDir Path dir) throws Exception {
        Path lastSegment;
        long sizeBefore;
        try (ModuleWal wal = new ModuleWal(ModuleId.ORDER, dir, CONFIG)) {
            for (int i = 1; i <= 12; i++) {
                assertEquals(Status.OK, append(wal, kafkaRecord(i, "v" + i)).status());
            }
            lastSegment = dir.resolve(String.format("%020d.wal", 10));
            sizeBefore = Files.size(lastSegment);
        }
        Files.write(lastSegment, new byte[100], StandardOpenOption.APPEND);
        assertTrue(Files.size(lastSegment) > sizeBefore);

        try (ModuleWal wal = new ModuleWal(ModuleId.ORDER, dir, CONFIG)) {
            assertEquals(12, wal.lastOpSeq());
            assertEquals(sizeBefore, Files.size(lastSegment));
        }
    }

    private static AppendResult append(ModuleWal wal, WalRecord record) throws Exception {
        return wal.append(record).get(5, TimeUnit.SECONDS);
    }

    private static WalRecord kafkaRecord(long opSeq, String value) {
        return new WalRecord(
                ModuleId.ORDER.id(), RecordType.INPUT_APPLIED.id(), 0, 0,
                opSeq, 0, 1,
                new KafkaInputRef(1, 0, opSeq),
                0,
                List.of(new KafkaWalOutput(2, 0, 0, List.of(), new byte[]{1},
                        value.getBytes(StandardCharsets.UTF_8))));
    }

    private static WalRecord aeronRecord(long opSeq, long linkSeq) {
        return new WalRecord(
                ModuleId.ORDER.id(), RecordType.INPUT_APPLIED.id(), LinkType.FREEZE.id(), 0,
                opSeq, linkSeq, 1,
                new KafkaInputRef(1, 0, opSeq),
                0,
                List.of(new AeronWalOutput(1001, linkSeq, 0, 1, new byte[]{9})));
    }
}
