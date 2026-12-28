package com.exchange.common.rpc;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import org.junit.jupiter.api.Test;

class FreezeBatchRecordCodecTest {

    @Test
    void roundTripKeepsSlotLastSequenceAndConsumedCount() {
        byte[] encoded = FreezeBatchRecordCodec.encode(1, 1_003L, 5);
        assertThat(encoded).hasSize(FreezeBatchRecordCodec.LENGTH);
        assertThat(FreezeBatchRecordCodec.isRecord(encoded)).isTrue();

        FreezeBatchRecordCodec.Record record = FreezeBatchRecordCodec.decode(encoded);
        assertThat(record.slot()).isEqualTo(1);
        assertThat(record.sequence()).isEqualTo(1_003L);
        assertThat(record.consumedCount()).isEqualTo(5);
    }

    @Test
    void zeroConsumedCountIsAcceptedAsWatermarkNeutralReplayMarker() {
        byte[] encoded = FreezeBatchRecordCodec.encode(
                1, 1_003L, FreezeBatchRecordCodec.WATERMARK_NEUTRAL_COUNT);
        FreezeBatchRecordCodec.Record record = FreezeBatchRecordCodec.decode(encoded);
        assertThat(record.consumedCount()).isZero();
        assertThat(record.slot()).isEqualTo(1);
        assertThat(record.sequence()).isEqualTo(1_003L);
    }

    @Test
    void isRecordDistinguishesOtherPayloadsAndSettleRecord() {
        byte[] accountBatch = AccountCommandBatchCodec.encode(
                java.util.List.of(AccountCommandCodec.encodeFreeze(
                        101L, 1L, 1L, 1, 0, 10L)));
        assertThat(FreezeBatchRecordCodec.isRecord(accountBatch)).isFalse();
        byte[] settleRecord = SettleBatchRecordCodec.encode(1, 1L, 1);
        assertThat(FreezeBatchRecordCodec.isRecord(settleRecord)).isFalse();
        assertThat(SettleBatchRecordCodec.isRecord(
                FreezeBatchRecordCodec.encode(1, 1L, 1))).isFalse();
        byte[] singleCommand = AccountCommandCodec.encodeFreeze(101L, 1L, 1L, 1, 0, 10L);
        assertThat(FreezeBatchRecordCodec.isRecord(singleCommand)).isFalse();
        assertThat(FreezeBatchRecordCodec.isRecord(new byte[2])).isFalse();
        assertThat(FreezeBatchRecordCodec.isRecord(null)).isFalse();
    }

    @Test
    void rejectsInvalidFieldsAndMalformedPayloads() {
        assertThatThrownBy(() -> FreezeBatchRecordCodec.encode(-1, 1L, 1))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> FreezeBatchRecordCodec.encode(0, -1L, 1))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> FreezeBatchRecordCodec.encode(0, 1L, -1))
                .isInstanceOf(IllegalArgumentException.class);

        byte[] valid = FreezeBatchRecordCodec.encode(0, 1L, 1);
        assertThatThrownBy(() -> FreezeBatchRecordCodec.decode(new byte[3]))
                .isInstanceOf(IllegalArgumentException.class);
        byte[] wrongMagic = valid.clone();
        wrongMagic[0] ^= 0x01;
        assertThat(FreezeBatchRecordCodec.isRecord(wrongMagic)).isFalse();
        assertThatThrownBy(() -> FreezeBatchRecordCodec.decode(wrongMagic))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("magic");
        byte[] wrongVersion = valid.clone();
        wrongVersion[4] = 0;
        wrongVersion[5] = 2;
        assertThatThrownBy(() -> FreezeBatchRecordCodec.decode(wrongVersion))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("version");
        byte[] extended = new byte[valid.length + 1];
        System.arraycopy(valid, 0, extended, 0, valid.length);
        assertThatThrownBy(() -> FreezeBatchRecordCodec.decode(extended))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("trailing");
    }

    @Test
    void lengthAwareDecodeIgnoresReusedBufferTail() {
        byte[] valid = FreezeBatchRecordCodec.encode(1, 2_005L, 4);
        byte[] buffer = new byte[64];
        System.arraycopy(valid, 0, buffer, 0, valid.length);
        java.util.Arrays.fill(buffer, valid.length, buffer.length, (byte) 0x5A);
        assertThat(FreezeBatchRecordCodec.isRecord(buffer, valid.length)).isTrue();
        assertThat(FreezeBatchRecordCodec.isRecord(buffer, 3)).isFalse();
        FreezeBatchRecordCodec.Record record =
                FreezeBatchRecordCodec.decode(buffer, valid.length);
        assertThat(record.slot()).isEqualTo(1);
        assertThat(record.sequence()).isEqualTo(2_005L);
        assertThat(record.consumedCount()).isEqualTo(4);
        assertThatThrownBy(() -> FreezeBatchRecordCodec.decode(buffer, valid.length - 1))
                .isInstanceOf(IllegalArgumentException.class);
    }
}
