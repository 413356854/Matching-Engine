package com.me.seq.protocol;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.nio.charset.StandardCharsets;
import java.util.List;
import org.junit.jupiter.api.Test;

class WalRecordCodecTest {

    @Test
    void roundTripsKafkaInputAndOutput() {
        WalRecord record = new WalRecord(
                ModuleId.ACCOUNT.id(), RecordType.INPUT_APPLIED.id(), 0, 0,
                10, 0, 7,
                new KafkaInputRef(1, 2, 100),
                0,
                List.of(new KafkaWalOutput(3, 4, 0,
                        List.of(new WalOutputHeader("h", "v")),
                        "key".getBytes(StandardCharsets.UTF_8),
                        "value".getBytes(StandardCharsets.UTF_8))));

        byte[] encoded = WalRecordCodec.encode(record);
        assertEquals(encoded.length, WalRecordCodec.totalLength(encoded));
        WalRecord decoded = WalRecordCodec.decode(encoded);

        assertEquals(record, decoded);
        assertArrayEquals(record.inputRef().toString().getBytes(), decoded.inputRef().toString().getBytes());
    }

    @Test
    void roundTripsPeerInputAndAeronOutput() {
        WalRecord record = new WalRecord(
                ModuleId.ORDER.id(), RecordType.INPUT_APPLIED.id(), LinkType.FREEZE_ACK.id(), 0,
                11, 5, 9,
                new PeerInputRef(ModuleId.ACCOUNT.id(), LinkType.FREEZE.id(), 57, 0, 1),
                123,
                List.of(new AeronWalOutput(1002, 5, 0, 1,
                        "payload".getBytes(StandardCharsets.UTF_8))));

        WalRecord decoded = WalRecordCodec.decode(WalRecordCodec.encode(record));
        assertEquals(record, decoded);
    }

    @Test
    void roundTripsAdminInput() {
        WalRecord record = new WalRecord(
                ModuleId.ACCOUNT.id(), RecordType.INPUT_APPLIED.id(), LinkType.DEPOSIT.id(), 0,
                12, 3, 1,
                new AdminInputRef(99, 3),
                0,
                List.of(new AeronWalOutput(1005, 3, 0, 1, new byte[]{1, 2, 3})));

        assertEquals(record, WalRecordCodec.decode(WalRecordCodec.encode(record)));
    }

    @Test
    void detectsBodyCorruption() {
        WalRecord record = new WalRecord(
                ModuleId.ORDER.id(), RecordType.INPUT_APPLIED.id(), 0, 0,
                1, 0, 1,
                new KafkaInputRef(1, 0, 0),
                0,
                List.of(new KafkaWalOutput(1, 0, 0, List.of(), new byte[]{1},
                        new byte[]{2, 3, 4, 5})));

        byte[] encoded = WalRecordCodec.encode(record);
        encoded[60] ^= 0x7F;
        assertThrows(WalRecordCodec.CrcException.class, () -> WalRecordCodec.decode(encoded));
    }

    @Test
    void rejectsTwoDifferentAeronLinkSeqs() {
        assertThrows(IllegalArgumentException.class, () -> new WalRecord(
                ModuleId.ORDER.id(), RecordType.INPUT_APPLIED.id(), LinkType.SETTLE.id(), 0,
                1, 5, 1,
                new KafkaInputRef(1, 0, 0),
                0,
                List.of(
                        new AeronWalOutput(1003, 5, 0, 2, new byte[]{1}),
                        new AeronWalOutput(1003, 6, 1, 2, new byte[]{2}))));
    }

    @Test
    void rejectsHeaderLinkSeqMismatch() {
        assertThrows(IllegalArgumentException.class, () -> new WalRecord(
                ModuleId.ORDER.id(), RecordType.INPUT_APPLIED.id(), LinkType.SETTLE.id(), 0,
                1, 5, 1,
                new KafkaInputRef(1, 0, 0),
                0,
                List.of(new AeronWalOutput(1003, 6, 0, 1, new byte[]{1}))));
    }

    @Test
    void rejectsMissingLinkTypeForAeronOutput() {
        assertThrows(IllegalArgumentException.class, () -> new WalRecord(
                ModuleId.ORDER.id(), RecordType.INPUT_APPLIED.id(), 0, 0,
                1, 0, 1,
                new KafkaInputRef(1, 0, 0),
                0,
                List.of(new AeronWalOutput(1003, 5, 0, 1, new byte[]{1}))));
    }
}
