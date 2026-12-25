package com.exchange.common.rpc;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.util.List;
import org.junit.jupiter.api.Test;

class SlotWalEnvelopeTest {

    @Test
    void roundTripKeepsBatchSequenceAndRecords() {
        byte[] first = "first-payload".getBytes(StandardCharsets.UTF_8);
        byte[] second = "second-payload".getBytes(StandardCharsets.UTF_8);
        byte[] third = "third-payload".getBytes(StandardCharsets.UTF_8);
        SlotWalEnvelope.Envelope envelope = SlotWalEnvelope.decode(
                SlotWalEnvelope.encodeBatch(3, 42L, List.of(first, second, third)));
        assertThat(envelope.slot()).isEqualTo(3);
        // 整个批次只有一个序列号，批内记录不再各自带 sequence。
        assertThat(envelope.sequence()).isEqualTo(42L);
        assertThat(envelope.recordCount()).isEqualTo(3);
        assertThat(envelope.records()).extracting(SlotWalEnvelope.Record::payload)
                .containsExactly(first, second, third);
    }

    @Test
    void singleEncodeIsBatchOfOne() {
        byte[] payload = "message-payload".getBytes(StandardCharsets.UTF_8);
        SlotWalEnvelope.Envelope envelope = SlotWalEnvelope.decode(
                SlotWalEnvelope.encode(42L, 3, payload));
        assertThat(envelope.slot()).isEqualTo(3);
        assertThat(envelope.sequence()).isEqualTo(42L);
        assertThat(envelope.recordCount()).isEqualTo(1);
        assertThat(envelope.records().get(0).payload()).isEqualTo(payload);
    }

    @Test
    void roundTripKeepsSourceOrderProgressForAccountApplied() {
        byte[] payload = "freeze".getBytes(StandardCharsets.UTF_8);
        List<SlotWalEnvelope.SourceProgress> sources = List.of(
                new SlotWalEnvelope.SourceProgress(
                        0, OrderSlotBatchCodec.Lane.INSERT, 120L),
                new SlotWalEnvelope.SourceProgress(
                        1, OrderSlotBatchCodec.Lane.UPDATE, 150L));
        SlotWalEnvelope.Envelope envelope = SlotWalEnvelope.decode(
                SlotWalEnvelope.encodeBatch(1, 42L, List.of(payload), sources));
        assertThat(envelope.sources()).containsExactlyElementsOf(sources);
        assertThat(envelope.records().get(0).payload()).isEqualTo(payload);
    }

    @Test
    void decodesLegacySingleRecordEnvelope() {
        byte[] payload = "legacy".getBytes(StandardCharsets.UTF_8);
        ByteBuffer buffer = ByteBuffer.allocate(SlotWalEnvelope.HEADER_LENGTH + payload.length)
                .order(ByteOrder.BIG_ENDIAN);
        buffer.putInt(SlotWalEnvelope.MAGIC)
                .putShort(SlotWalEnvelope.LEGACY_SINGLE_VERSION)
                .putInt(1)
                .putLong(7L)
                .put(payload);
        SlotWalEnvelope.Envelope envelope = SlotWalEnvelope.decode(buffer.array());
        assertThat(envelope.slot()).isEqualTo(1);
        assertThat(envelope.sequence()).isEqualTo(7L);
        assertThat(envelope.recordCount()).isEqualTo(1);
        assertThat(envelope.records().get(0).payload()).isEqualTo(payload);
    }

    @Test
    void decodesLegacyVersion3BatchWithoutSourceProgress() {
        byte[] payload = "legacy-batch".getBytes(StandardCharsets.UTF_8);
        ByteBuffer buffer = ByteBuffer.allocate(
                        SlotWalEnvelope.BATCH_HEADER_LENGTH
                                + SlotWalEnvelope.RECORD_HEADER_LENGTH + payload.length)
                .order(ByteOrder.BIG_ENDIAN);
        buffer.putInt(SlotWalEnvelope.MAGIC)
                .putShort(SlotWalEnvelope.LEGACY_BATCH_VERSION)
                .putInt(2)
                .putLong(9L)
                .putInt(1)
                .putInt(payload.length)
                .put(payload);
        SlotWalEnvelope.Envelope envelope = SlotWalEnvelope.decode(buffer.array());
        assertThat(envelope.sequence()).isEqualTo(9L);
        assertThat(envelope.sources()).isEmpty();
        assertThat(envelope.records().get(0).payload()).isEqualTo(payload);
    }

    @Test
    void rejectsOldPerRecordSequenceVersionAndInvalidEnvelope() {
        byte[] oldVersion = SlotWalEnvelope.encodeBatch(0, 1L, List.of(new byte[] {1}));
        ByteBuffer.wrap(oldVersion).order(ByteOrder.BIG_ENDIAN).putShort(4, (short) 2);
        assertThatThrownBy(() -> SlotWalEnvelope.decode(oldVersion))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("version");
        assertThatThrownBy(() -> SlotWalEnvelope.decode(new byte[3]))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> SlotWalEnvelope.decode(new byte[SlotWalEnvelope.HEADER_LENGTH]))
                .isInstanceOf(IllegalArgumentException.class);
        assertThat(SlotWalEnvelope.tryDecode(new byte[SlotWalEnvelope.HEADER_LENGTH])).isNull();
    }
}
