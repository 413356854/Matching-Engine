package com.me.seq.protocol;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.List;
import org.junit.jupiter.api.Test;

/** 原始 WAL 帧的解析 / logSeq patch / CRC 校验。 */
class RawWalRecordTest {

    @Test
    void parsesAndPatchesLogSeqWithoutTouchingBody() {
        WalRecord record = sampleRecord();
        RawWalRecord raw = RawWalRecord.of(record);
        assertEquals(0, raw.logSeq());
        assertEquals(record.linkSeq(), raw.linkSeq());
        assertEquals(record.opSeq(), raw.opSeq());

        raw.assignLogSeq(42);
        assertEquals(42, raw.logSeq());

        // 原 frame 仍然可解析，CRC 已被重算。
        RawWalRecord reparsed = RawWalRecord.parse(raw.frame());
        assertEquals(42, reparsed.logSeq());

        ByteBuffer payload = ByteBuffer.wrap(raw.frame(), RawWalRecord.PREFIX_BYTES,
                        raw.frame().length - RawWalRecord.PREFIX_BYTES)
                .slice().order(ByteOrder.LITTLE_ENDIAN);
        WalRecord decoded = WalRecordCodec.decode(payload);
        assertEquals(42, decoded.logSeq());
        assertEquals(record.linkSeq(), decoded.linkSeq());
        assertEquals(record.opSeq(), decoded.opSeq());
        assertEquals(record.inputRef(), decoded.inputRef());
        assertEquals(record.outputs(), decoded.outputs());
    }

    @Test
    void patchedFrameIsByteIdenticalToFullReencode() {
        WalRecord record = sampleRecord();
        int payloadLength = WalRecordCodec.encodedLength(record);
        byte[] expected = new byte[RawWalRecord.PREFIX_BYTES + payloadLength];
        expected[0] = (byte) (payloadLength >>> 24);
        expected[1] = (byte) (payloadLength >>> 16);
        expected[2] = (byte) (payloadLength >>> 8);
        expected[3] = (byte) payloadLength;
        WalRecordCodec.encode(record, 42, expected, RawWalRecord.PREFIX_BYTES);

        RawWalRecord raw = RawWalRecord.of(record);
        raw.assignLogSeq(42);
        assertArrayEquals(expected, raw.frame());
    }

    @Test
    void rejectsCorruptedCrc() {
        RawWalRecord raw = RawWalRecord.of(sampleRecord());
        byte[] frame = raw.frame();
        frame[frame.length - 1] ^= 0x7F;
        assertThrows(WalRecordCodec.CrcException.class, () -> RawWalRecord.parse(frame));
    }

    private static WalRecord sampleRecord() {
        return new WalRecord(ModuleId.ORDER.id(), RecordType.INPUT_APPLIED.id(),
                LinkType.FREEZE.id(), 11, 5, 0, new KafkaInputRef(1, 2, 3),
                List.of(new AeronWalOutput(2002, 5, 0, 1, new byte[]{1, 2, 3, 4})));
    }
}
