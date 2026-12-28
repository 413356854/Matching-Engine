package com.exchange.common.rpc;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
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
    void encodeBatchIntoMatchesEncodeAndHonorsTargetCapacity() {
        byte[] first = "first".getBytes(StandardCharsets.UTF_8);
        byte[] second = new byte[0];
        List<SlotWalEnvelope.SourceProgress> sources = List.of(
                new SlotWalEnvelope.SourceProgress(
                        1, OrderSlotBatchCodec.Lane.UPDATE, 9L));
        byte[] expected = SlotWalEnvelope.encodeBatch(2, 33L, List.of(first, second), sources);
        assertThat(SlotWalEnvelope.encodedBatchLength(
                2, 33L, List.of(first, second), sources)).isEqualTo(expected.length);

        byte[] target = new byte[expected.length + 7];
        java.util.Arrays.fill(target, (byte) 0x7F);
        int length = SlotWalEnvelope.encodeBatchInto(
                2, 33L, List.of(first, second), sources, target);
        assertThat(length).isEqualTo(expected.length);
        assertThat(java.util.Arrays.copyOf(target, length)).isEqualTo(expected);
        assertThat(target[length]).isEqualTo((byte) 0x7F);
        assertThat(SlotWalEnvelope.decode(java.util.Arrays.copyOf(target, length)).sequence())
                .isEqualTo(33L);

        assertThatThrownBy(() -> SlotWalEnvelope.encodeBatchInto(
                2, 33L, List.of(first), List.of(), new byte[4]))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("too small");
    }

    @Test
    void decodedViewReturnsZeroCopySlicesAndReusesScratchAcrossMessages() {
        byte[] first = "first-payload".getBytes(StandardCharsets.UTF_8);
        byte[] second = new byte[0];
        byte[] third = "third".getBytes(StandardCharsets.UTF_8);
        List<SlotWalEnvelope.SourceProgress> sources = List.of(
                new SlotWalEnvelope.SourceProgress(1, OrderSlotBatchCodec.Lane.UPDATE, 7L));
        byte[] encoded = SlotWalEnvelope.encodeBatch(
                2, 42L, List.of(first, second, third), sources);
        byte[] buffer = new byte[encoded.length + 17];
        java.util.Arrays.fill(buffer, (byte) 0x7F);
        System.arraycopy(encoded, 0, buffer, 0, encoded.length);

        SlotWalEnvelope.DecodedView view = new SlotWalEnvelope.DecodedView();
        assertThat(view.decode(buffer, encoded.length)).isSameAs(view);
        assertThat(view.source()).isSameAs(buffer);
        assertThat(view.slot()).isEqualTo(2);
        assertThat(view.sequence()).isEqualTo(42L);
        assertThat(view.recordCount()).isEqualTo(3);
        assertThat(view.sources()).containsExactlyElementsOf(sources);
        assertThat(java.util.Arrays.copyOfRange(
                buffer, view.recordOffset(0), view.recordOffset(0) + view.recordLength(0)))
                .isEqualTo(first);
        assertThat(view.recordLength(1)).isZero();
        assertThat(java.util.Arrays.copyOfRange(
                buffer, view.recordOffset(2), view.recordOffset(2) + view.recordLength(2)))
                .isEqualTo(third);

        // 复用同一 view 解码更长的新消息：扩容 offsets/lengths 并清空 sources。
        java.util.List<byte[]> big = new java.util.ArrayList<>();
        for (int i = 0; i < 40; i++) {
            big.add(new byte[i + 1]);
        }
        byte[] next = SlotWalEnvelope.encodeBatch(0, 100L, big);
        assertThat(view.decode(next, next.length)).isSameAs(view);
        assertThat(view.slot()).isZero();
        assertThat(view.sequence()).isEqualTo(100L);
        assertThat(view.recordCount()).isEqualTo(40);
        assertThat(view.sources()).isEmpty();
        for (int i = 0; i < 40; i++) {
            assertThat(view.recordLength(i)).isEqualTo(i + 1);
        }

        // 旧单条 v1 信封也可视图解码。
        byte[] legacyPayload = "legacy".getBytes(StandardCharsets.UTF_8);
        ByteBuffer legacy = ByteBuffer.allocate(SlotWalEnvelope.HEADER_LENGTH + legacyPayload.length)
                .order(ByteOrder.BIG_ENDIAN)
                .putInt(SlotWalEnvelope.MAGIC)
                .putShort(SlotWalEnvelope.LEGACY_SINGLE_VERSION)
                .putInt(3)
                .putLong(9L)
                .put(legacyPayload);
        assertThat(view.decode(legacy.array(), legacy.capacity())).isSameAs(view);
        assertThat(view.slot()).isEqualTo(3);
        assertThat(view.sequence()).isEqualTo(9L);
        assertThat(view.recordCount()).isEqualTo(1);
        assertThat(java.util.Arrays.copyOfRange(
                legacy.array(), view.recordOffset(0),
                view.recordOffset(0) + view.recordLength(0)))
                .isEqualTo(legacyPayload);

        // 与 decode 一致：损坏/尾部多余/版本不支持均拒绝。
        assertThatThrownBy(() -> view.decode(encoded, encoded.length + 1))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> view.decode(
                java.util.Arrays.copyOf(encoded, encoded.length - 1), encoded.length - 1))
                .isInstanceOf(IllegalArgumentException.class);
        byte[] wrongVersion = encoded.clone();
        ByteBuffer.wrap(wrongVersion).order(ByteOrder.BIG_ENDIAN).putShort(4, (short) 2);
        assertThatThrownBy(() -> view.decode(wrongVersion, wrongVersion.length))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("version");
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

    @Test
    void sliceEncodeMatchesListEncodeByteForByteAndValidatesSlices() {
        byte[] first = "first-payload".getBytes(StandardCharsets.UTF_8);
        byte[] second = new byte[0];
        byte[] third = "third".getBytes(StandardCharsets.UTF_8);
        List<SlotWalEnvelope.SourceProgress> sources = List.of(
                new SlotWalEnvelope.SourceProgress(0, OrderSlotBatchCodec.Lane.INSERT, 3L),
                new SlotWalEnvelope.SourceProgress(1, OrderSlotBatchCodec.Lane.UPDATE, 7L));
        List<byte[]> payloads = List.of(first, second, third);
        byte[] expected = SlotWalEnvelope.encodeBatch(2, 42L, payloads, sources);

        byte[] data = new byte[first.length + second.length + third.length + 8];
        int pos = 0;
        int[] offsets = new int[4];
        offsets[0] = 0;
        System.arraycopy(first, 0, data, pos, first.length);
        pos += first.length;
        offsets[1] = pos;
        pos += second.length;
        offsets[2] = pos;
        System.arraycopy(third, 0, data, pos, third.length);
        pos += third.length;
        offsets[3] = pos;

        assertThat(SlotWalEnvelope.encodedBatchLength(
                2, 42L, data, offsets, 3, sources)).isEqualTo(expected.length);
        byte[] target = new byte[expected.length + 5];
        Arrays.fill(target, (byte) 0x7F);
        int length = SlotWalEnvelope.encodeBatchInto(
                2, 42L, data, offsets, 3, sources, target);
        assertThat(length).isEqualTo(expected.length);
        assertThat(Arrays.copyOf(target, length)).isEqualTo(expected);
        assertThat(target[length]).isEqualTo((byte) 0x7F);

        assertThatThrownBy(() -> SlotWalEnvelope.encodeBatchInto(
                2, 42L, data, offsets, 3, sources, new byte[length - 1]))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("too small");
        int[] badOffsets = offsets.clone();
        badOffsets[2] = data.length + 1;
        assertThatThrownBy(() -> SlotWalEnvelope.encodedBatchLength(
                2, 42L, data, badOffsets, 3, sources))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> SlotWalEnvelope.encodedBatchLength(
                2, 42L, data, offsets, 0, sources))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> SlotWalEnvelope.encodedBatchLength(
                2, 42L, data, new int[2], 3, sources))
                .isInstanceOf(IllegalArgumentException.class);
    }
}
