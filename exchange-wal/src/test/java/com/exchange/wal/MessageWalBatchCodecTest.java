package com.exchange.wal;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.util.List;
import org.junit.jupiter.api.Test;

/** WAL 批次记录：字段校验与线格式编解码。 */
class MessageWalBatchCodecTest {

    @Test
    void encodeIntoMatchesEncodeAndRejectsSmallOrNullTarget() {
        byte[] first = "first".getBytes(StandardCharsets.UTF_8);
        byte[] second = "second-record".getBytes(StandardCharsets.UTF_8);
        WalBatchRecord batch = WalBatchRecord.of(
                41L, 2, WalBatchRecord.TypeSource.ORDER_UPDATE, List.of(first, second));
        byte[] expected = MessageWalBatchCodec.encode(batch);
        assertThat(MessageWalBatchCodec.encodedLength(batch)).isEqualTo(expected.length);

        byte[] target = new byte[expected.length + 9];
        java.util.Arrays.fill(target, (byte) 0x7F);
        int length = MessageWalBatchCodec.encodeInto(batch, target);
        assertThat(length).isEqualTo(expected.length);
        assertThat(java.util.Arrays.copyOf(target, length)).isEqualTo(expected);
        assertThat(target[length]).isEqualTo((byte) 0x7F);

        assertThatThrownBy(() -> MessageWalBatchCodec.encodeInto(batch, new byte[4]))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("too small");
        assertThatThrownBy(() -> MessageWalBatchCodec.encodeInto(batch, null))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> MessageWalBatchCodec.encodedLength(null))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void roundTripPreservesBatchSequenceMetadataAndRecordOrder() {
        byte[] first = "first".getBytes(StandardCharsets.UTF_8);
        byte[] second = "second-record".getBytes(StandardCharsets.UTF_8);
        byte[] third = new byte[0];
        WalBatchRecord batch = WalBatchRecord.of(
                41L, 2, WalBatchRecord.TypeSource.ORDER_UPDATE, List.of(first, second, third));

        assertThat(batch.sequence()).isEqualTo(41L);
        assertThat(batch.recordCount()).isEqualTo(3);
        assertThat(batch.slotSource()).isEqualTo(2);
        assertThat(batch.typeSource()).isEqualTo(WalBatchRecord.TypeSource.ORDER_UPDATE);

        byte[] encoded = MessageWalBatchCodec.encode(batch);
        assertThat(encoded).hasSize(
                MessageWalBatchCodec.HEADER_LENGTH
                        + 3 * MessageWalBatchCodec.RECORD_HEADER_LENGTH
                        + first.length + second.length + third.length);
        assertThat(MessageWalBatchCodec.isBatch(encoded)).isTrue();

        WalBatchRecord decoded = MessageWalBatchCodec.decode(encoded);
        assertThat(decoded.sequence()).isEqualTo(41L);
        assertThat(decoded.recordCount()).isEqualTo(3);
        assertThat(decoded.slotSource()).isEqualTo(2);
        assertThat(decoded.typeSource()).isEqualTo(WalBatchRecord.TypeSource.ORDER_UPDATE);
        assertThat(decoded.records()).hasSize(3);
        assertThat(decoded.records().get(0)).isEqualTo(first);
        assertThat(decoded.records().get(1)).isEqualTo(second);
        assertThat(decoded.records().get(2)).isEqualTo(third);
        assertThat(decoded.flattenedRecords())
                .extracting(WalRecord::sequence)
                .containsExactly(41L, 41L, 41L);
        assertThat(decoded.flattenedRecords())
                .extracting(WalRecord::payload)
                .containsExactly(first, second, third);
    }

    @Test
    void recordRejectsInvalidSequenceAndEmptyRecords() {
        byte[] one = new byte[] {1};
        assertThatThrownBy(() -> WalBatchRecord.of(
                0L, 0, WalBatchRecord.TypeSource.ORDER_INSERT, List.of(one)))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("sequence");
        assertThatThrownBy(() -> WalBatchRecord.of(
                1L, -1, WalBatchRecord.TypeSource.ACCOUNT, List.of(one)))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("slotSource");
        assertThatThrownBy(() -> WalBatchRecord.of(
                1L, 0, WalBatchRecord.TypeSource.ACCOUNT, List.of()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("empty");
        assertThatThrownBy(() -> WalBatchRecord.of(
                1L, 0, WalBatchRecord.TypeSource.LEGACY_MESSAGE, List.of(one, one)))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("LEGACY_MESSAGE");
    }

    @Test
    void typeSourceMustMatchWalKind() {
        assertThat(WalBatchRecord.TypeSource.ORDER_INSERT.supports(MessageWalKind.ORDER)).isTrue();
        assertThat(WalBatchRecord.TypeSource.ORDER_UPDATE.supports(MessageWalKind.ORDER)).isTrue();
        assertThat(WalBatchRecord.TypeSource.ACCOUNT.supports(MessageWalKind.ACCOUNT)).isTrue();
        assertThat(WalBatchRecord.TypeSource.ACCOUNT.supports(MessageWalKind.ORDER)).isFalse();
        assertThat(WalBatchRecord.TypeSource.ORDER_INSERT.supports(MessageWalKind.ACCOUNT))
                .isFalse();
        assertThat(WalBatchRecord.TypeSource.LEGACY_MESSAGE.supports(MessageWalKind.ORDER))
                .isTrue();
        assertThat(WalBatchRecord.TypeSource.LEGACY_MESSAGE.supports(MessageWalKind.ACCOUNT))
                .isTrue();
    }

    @Test
    void decodeRejectsBadMagicVersionFlagsCountAndTrailingBytes() {
        WalBatchRecord batch = WalBatchRecord.of(
                1L, 0, WalBatchRecord.TypeSource.ACCOUNT,
                List.of(new byte[] {1, 2}, new byte[] {3}));
        byte[] valid = MessageWalBatchCodec.encode(batch);

        byte[] badMagic = valid.clone();
        badMagic[0] = 0;
        assertThatThrownBy(() -> MessageWalBatchCodec.decode(badMagic))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("magic");

        byte[] badVersion = valid.clone();
        ByteBuffer.wrap(badVersion).order(ByteOrder.BIG_ENDIAN).putShort(4, (short) 9);
        assertThatThrownBy(() -> MessageWalBatchCodec.decode(badVersion))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("version");

        byte[] badFlags = valid.clone();
        badFlags[7] = 1;
        assertThatThrownBy(() -> MessageWalBatchCodec.decode(badFlags))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("flags");

        byte[] zeroCount = valid.clone();
        ByteBuffer.wrap(zeroCount).order(ByteOrder.BIG_ENDIAN).putInt(20, 0);
        assertThatThrownBy(() -> MessageWalBatchCodec.decode(zeroCount))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("count");

        byte[] trailing = new byte[valid.length + 1];
        System.arraycopy(valid, 0, trailing, 0, valid.length);
        assertThatThrownBy(() -> MessageWalBatchCodec.decode(trailing))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("trailing");

        assertThatThrownBy(() -> MessageWalBatchCodec.decode(
                java.util.Arrays.copyOf(valid, valid.length - 2)))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("truncated");
    }

    @Test
    void sliceBackedBatchEncodesIdenticallyToListBackedBatchAndReleasesPool() {
        byte[] first = "first".getBytes(StandardCharsets.UTF_8);
        byte[] second = "second-record".getBytes(StandardCharsets.UTF_8);
        byte[] third = new byte[0];
        WalBatchRecord listBatch = WalBatchRecord.of(
                41L, 2, WalBatchRecord.TypeSource.ACCOUNT, List.of(first, second, third));
        WalBatchPayloadPool pool = new WalBatchPayloadPool();
        WalBatchPayload payload = pool.acquireEmpty();
        payload.append(first, 0, first.length);
        payload.append(second, 0, second.length);
        payload.append(third, 0, 0);
        payload.prepareHandoff();
        WalBatchRecord sliceBatch = WalBatchRecord.ofPayload(
                41L, 2, WalBatchRecord.TypeSource.ACCOUNT, payload);

        assertThat(sliceBatch.recordCount()).isEqualTo(3);
        assertThat(MessageWalBatchCodec.encodedLength(sliceBatch))
                .isEqualTo(MessageWalBatchCodec.encodedLength(listBatch));
        assertThat(MessageWalBatchCodec.encode(sliceBatch))
                .isEqualTo(MessageWalBatchCodec.encode(listBatch));
        assertThat(sliceBatch.records()).containsExactly(first, second, third);
        assertThat(sliceBatch.sameContent(listBatch)).isTrue();
        assertThat(listBatch.sameContent(sliceBatch)).isTrue();
        assertThat(sliceBatch.flattenedRecords()).extracting(WalRecord::payload)
                .containsExactly(first, second, third);

        // 模拟 writer 与分发两个引用分别释放：归零后对象回池并可重置复用。
        sliceBatch.release();
        assertThat(pool.pooledCount()).isZero();
        sliceBatch.release();
        assertThat(pool.pooledCount()).isEqualTo(1);
        WalBatchPayload reused = pool.acquireEmpty();
        assertThat(reused.count()).isZero();
        assertThat(pool.pooledCount()).isZero();
        assertThatThrownBy(sliceBatch::release)
                .isInstanceOf(IllegalStateException.class);
    }
}
