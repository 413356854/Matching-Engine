package com.me.seq.protocol;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.util.List;
import org.junit.jupiter.api.Test;

/** WAL 输出 → Aeron 线上帧（长度前缀 + 原始 payload）。 */
class QueueFrameCodecTest {

    @Test
    void restoresLengthPrefixedFrameFromWalPayload() {
        WalRecord record = new WalRecord(ModuleId.ORDER.id(), RecordType.INPUT_APPLIED.id(), LinkType.FREEZE.id(), 7, 3, 0, new KafkaInputRef(1, 0, 7), List.of(new AeronWalOutput(2002, 3, 0, 1, new byte[]{9, 8, 7})));

        byte[] frame = QueueFrameCodec.encode(record);

        assertEquals(7, frame.length);
        assertArrayEquals(new byte[]{0, 0, 0, 3, 9, 8, 7}, frame);
    }

    @Test
    void rejectsRecordWithoutAeronOutput() {
        WalRecord record = new WalRecord(ModuleId.ORDER.id(), RecordType.INPUT_APPLIED.id(), 0, 7, 0, 0, new KafkaInputRef(1, 0, 7), List.of());

        assertThrows(IllegalStateException.class, () -> QueueFrameCodec.encode(record));
    }
}
