package com.me.seq.receiver;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;

import com.me.seq.protocol.AeronWalOutput;
import com.me.seq.protocol.LinkType;
import com.me.seq.protocol.ModuleId;
import com.me.seq.protocol.RecordType;
import com.me.seq.protocol.WalRecord;
import com.me.seq.protocol.WalRecordCodec;
import java.nio.ByteBuffer;
import java.util.List;
import org.agrona.concurrent.UnsafeBuffer;
import org.junit.jupiter.api.Test;

/** SeqReceiver 的 DirectBuffer -> ByteBuffer 零拷贝视图。 */
class SeqReceiverDirectViewTest {

    @Test
    void decodesDirectBufferRegionWithoutCopy() {
        WalRecord record = sampleRecord();
        byte[] encoded = WalRecordCodec.encode(record);
        ByteBuffer direct = ByteBuffer.allocateDirect(encoded.length + 64);
        UnsafeBuffer buffer = new UnsafeBuffer(direct);

        int recordOffset = 21;
        buffer.putBytes(recordOffset, encoded);

        ByteBuffer view = SeqReceiver.directView(buffer, recordOffset, encoded.length);
        assertNotNull(view);
        assertEquals(record, WalRecordCodec.decode(view));
    }

    @Test
    void honoursWrapAdjustmentOfSlicedBuffer() {
        WalRecord record = sampleRecord();
        byte[] encoded = WalRecordCodec.encode(record);
        ByteBuffer direct = ByteBuffer.allocateDirect(encoded.length + 64);

        // wrapAdjustment=8：索引 0 对应 direct[8]。
        UnsafeBuffer sliced = new UnsafeBuffer(direct, 8, direct.capacity() - 8);
        int recordIndex = 13;
        sliced.putBytes(recordIndex, encoded);

        ByteBuffer view = SeqReceiver.directView(sliced, recordIndex, encoded.length);
        assertNotNull(view);
        assertEquals(record, WalRecordCodec.decode(view));
    }

    @Test
    void heapBackedBufferFallsBackToCopyPath() {
        UnsafeBuffer heap = new UnsafeBuffer(new byte[128]);
        assertNull(SeqReceiver.directView(heap, 0, 16));
    }

    private static WalRecord sampleRecord() {
        return new WalRecord(ModuleId.ORDER.id(), RecordType.INPUT_APPLIED.id(), LinkType.FREEZE_ACK.id(), 5, 3, 0, new com.me.seq.protocol.PeerInputRef(ModuleId.ACCOUNT.id(),
                        LinkType.FREEZE.id(), 3, 0, 1), List.of(new AeronWalOutput(1002, 3, 0, 1, new byte[]{1, 2, 3, 4})));
    }
}
