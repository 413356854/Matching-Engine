package com.me.seq.protocol;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.List;
import org.junit.jupiter.api.Test;

class WalRecordCodecTest {

    @Test
    void roundTripsKafkaInputAndOutput() {
        WalRecord record = new WalRecord(ModuleId.ACCOUNT.id(), RecordType.INPUT_APPLIED.id(), 0, 10, 0, 0, new KafkaInputRef(1, 2, 100), List.of(new KafkaWalOutput(3, 4, 0,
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
        WalRecord record = new WalRecord(ModuleId.ORDER.id(), RecordType.INPUT_APPLIED.id(), LinkType.FREEZE_ACK.id(), 11, 5, 0, new PeerInputRef(ModuleId.ACCOUNT.id(), LinkType.FREEZE.id(), 57, 0, 1), List.of(new AeronWalOutput(1002, 5, 0, 1,
                        "payload".getBytes(StandardCharsets.UTF_8))));

        WalRecord decoded = WalRecordCodec.decode(WalRecordCodec.encode(record));
        assertEquals(record, decoded);
    }

    @Test
    void roundTripsAdminInput() {
        WalRecord record = new WalRecord(ModuleId.ACCOUNT.id(), RecordType.INPUT_APPLIED.id(), LinkType.DEPOSIT.id(), 12, 3, 0, new AdminInputRef(99, 3), List.of(new AeronWalOutput(1005, 3, 0, 1, new byte[]{1, 2, 3})));

        assertEquals(record, WalRecordCodec.decode(WalRecordCodec.encode(record)));
    }

    @Test
    void detectsBodyCorruption() {
        WalRecord record = new WalRecord(ModuleId.ORDER.id(), RecordType.INPUT_APPLIED.id(), 0, 1, 0, 0, new KafkaInputRef(1, 0, 0), List.of(new KafkaWalOutput(1, 0, 0, List.of(), new byte[]{1},
                        new byte[]{2, 3, 4, 5})));

        byte[] encoded = WalRecordCodec.encode(record);
        encoded[encoded.length - 1] ^= 0x7F;
        assertThrows(WalRecordCodec.CrcException.class, () -> WalRecordCodec.decode(encoded));
    }

    @Test
    void rejectsTwoDifferentAeronLinkSeqs() {
        assertThrows(IllegalArgumentException.class, () -> new WalRecord(ModuleId.ORDER.id(), RecordType.INPUT_APPLIED.id(), LinkType.SETTLE.id(), 1, 5, 0, new KafkaInputRef(1, 0, 0), List.of(
                        new AeronWalOutput(1003, 5, 0, 2, new byte[]{1}),
                        new AeronWalOutput(1003, 6, 1, 2, new byte[]{2}))));
    }

    @Test
    void rejectsHeaderLinkSeqMismatch() {
        assertThrows(IllegalArgumentException.class, () -> new WalRecord(ModuleId.ORDER.id(), RecordType.INPUT_APPLIED.id(), LinkType.SETTLE.id(), 1, 5, 0, new KafkaInputRef(1, 0, 0), List.of(new AeronWalOutput(1003, 6, 0, 1, new byte[]{1}))));
    }

    @Test
    void rejectsMissingLinkTypeForAeronOutput() {
        assertThrows(IllegalArgumentException.class, () -> new WalRecord(ModuleId.ORDER.id(), RecordType.INPUT_APPLIED.id(), 0, 1, 0, 0, new KafkaInputRef(1, 0, 0), List.of(new AeronWalOutput(1003, 5, 0, 1, new byte[]{1}))));
    }

    @Test
    void encodesIntoReusableBufferWithOffset() {
        WalRecord record = sampleRecord();
        byte[] expected = WalRecordCodec.encode(record);
        byte[] buffer = new byte[expected.length + 32];
        WalRecordCodec.encode(record, buffer, 7);

        assertArrayEquals(expected, Arrays.copyOfRange(buffer, 7, 7 + expected.length));
        assertEquals(record, WalRecordCodec.decode(
                ByteBuffer.wrap(buffer, 7, expected.length)));
    }

    @Test
    void decodesFromByteBufferAtCurrentPosition() {
        WalRecord record = sampleRecord();
        byte[] encoded = WalRecordCodec.encode(record);
        byte[] larger = new byte[encoded.length + 16];
        System.arraycopy(encoded, 0, larger, 6, encoded.length);

        ByteBuffer buffer = ByteBuffer.wrap(larger);
        buffer.position(6).limit(6 + encoded.length);

        assertEquals(encoded.length, WalRecordCodec.totalLength(buffer));
        assertEquals(record, WalRecordCodec.decode(buffer));
    }

    @Test
    void writesAndReadsLogSeqAndCoversItWithCrc() {
        WalRecord record = sampleRecord();
        byte[] encoded = WalRecordCodec.encode(record);
        assertEquals(0, WalRecordCodec.decode(encoded).logSeq());

        byte[] overridden = new byte[encoded.length];
        WalRecordCodec.encode(record, 99, overridden, 0);
        assertEquals(99, WalRecordCodec.decode(overridden).logSeq());

        // logSeq 位于头偏移 36，属于 CRC 覆盖范围。
        overridden[36] ^= 0x01;
        assertThrows(WalRecordCodec.CrcException.class, () -> WalRecordCodec.decode(overridden));
    }

    @Test
    void decodesFromReusableArrayWithLength() {
        WalRecord record = sampleRecord();
        byte[] encoded = WalRecordCodec.encode(record);
        byte[] buffer = new byte[encoded.length + 32];
        System.arraycopy(encoded, 0, buffer, 0, encoded.length);

        assertEquals(record, WalRecordCodec.decode(buffer, encoded.length));
    }

    private static WalRecord sampleRecord() {
        return new WalRecord(ModuleId.ORDER.id(), RecordType.INPUT_APPLIED.id(), LinkType.FREEZE_ACK.id(), 11, 5, 0, new PeerInputRef(ModuleId.ACCOUNT.id(), LinkType.FREEZE.id(), 57, 0, 1), List.of(new AeronWalOutput(1002, 5, 0, 1,
                        "payload".getBytes(StandardCharsets.UTF_8))));
    }
}
