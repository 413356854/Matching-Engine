package com.exchange.common.rpc;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import org.junit.jupiter.api.Test;

class SettleBatchRecordCodecTest {

    @Test
    void roundTripKeepsSlotLastSequenceAndConsumedCount() {
        byte[] encoded = SettleBatchRecordCodec.encode(1, 1_005L, 3);
        assertThat(encoded).hasSize(SettleBatchRecordCodec.LENGTH);
        assertThat(SettleBatchRecordCodec.isRecord(encoded)).isTrue();

        SettleBatchRecordCodec.Record record = SettleBatchRecordCodec.decode(encoded);
        assertThat(record.slot()).isEqualTo(1);
        assertThat(record.sequence()).isEqualTo(1_005L);
        assertThat(record.consumedCount()).isEqualTo(3);
    }

    @Test
    void zeroConsumedCountIsAcceptedAsWatermarkNeutralReplayMarker() {
        byte[] encoded = SettleBatchRecordCodec.encode(
                1, 1_005L, SettleBatchRecordCodec.WATERMARK_NEUTRAL_COUNT);
        SettleBatchRecordCodec.Record record = SettleBatchRecordCodec.decode(encoded);
        assertThat(record.consumedCount()).isZero();
        assertThat(record.slot()).isEqualTo(1);
        assertThat(record.sequence()).isEqualTo(1_005L);
    }

    @Test
    void isRecordDistinguishesOtherAccountPayloads() {
        byte[] accountBatch = AccountCommandBatchCodec.encode(
                java.util.List.of(AccountCommandCodec.encodeSettleFill(
                        101L, 1L, 1L, 0, 10L, 1, 5L)));
        assertThat(SettleBatchRecordCodec.isRecord(accountBatch)).isFalse();
        byte[] singleCommand = AccountCommandCodec.encodeDeposit(1L, 101L, 1, 10L);
        assertThat(SettleBatchRecordCodec.isRecord(singleCommand)).isFalse();
        assertThat(SettleBatchRecordCodec.isRecord(new byte[2])).isFalse();
        assertThat(SettleBatchRecordCodec.isRecord(null)).isFalse();
    }

    @Test
    void rejectsInvalidFieldsAndMalformedPayloads() {
        assertThatThrownBy(() -> SettleBatchRecordCodec.encode(-1, 1L, 1))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> SettleBatchRecordCodec.encode(0, -1L, 1))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> SettleBatchRecordCodec.encode(0, 1L, -1))
                .isInstanceOf(IllegalArgumentException.class);

        byte[] valid = SettleBatchRecordCodec.encode(0, 1L, 1);
        assertThatThrownBy(() -> SettleBatchRecordCodec.decode(new byte[3]))
                .isInstanceOf(IllegalArgumentException.class);
        byte[] wrongMagic = valid.clone();
        wrongMagic[0] ^= 0x01;
        assertThat(SettleBatchRecordCodec.isRecord(wrongMagic)).isFalse();
        assertThatThrownBy(() -> SettleBatchRecordCodec.decode(wrongMagic))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("magic");
        byte[] wrongVersion = valid.clone();
        wrongVersion[4] = 0;
        wrongVersion[5] = 2;
        assertThatThrownBy(() -> SettleBatchRecordCodec.decode(wrongVersion))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("version");
        byte[] extended = new byte[valid.length + 1];
        System.arraycopy(valid, 0, extended, 0, valid.length);
        assertThatThrownBy(() -> SettleBatchRecordCodec.decode(extended))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("trailing");
    }

    @Test
    void lengthAwareDecodeIgnoresReusedBufferTail() {
        byte[] valid = SettleBatchRecordCodec.encode(1, 1_005L, 3);
        byte[] buffer = new byte[64];
        System.arraycopy(valid, 0, buffer, 0, valid.length);
        java.util.Arrays.fill(buffer, valid.length, buffer.length, (byte) 0x5A);
        assertThat(SettleBatchRecordCodec.isRecord(buffer, valid.length)).isTrue();
        assertThat(SettleBatchRecordCodec.isRecord(buffer, 3)).isFalse();
        SettleBatchRecordCodec.Record record =
                SettleBatchRecordCodec.decode(buffer, valid.length);
        assertThat(record.slot()).isEqualTo(1);
        assertThat(record.sequence()).isEqualTo(1_005L);
        assertThat(record.consumedCount()).isEqualTo(3);
        assertThatThrownBy(() -> SettleBatchRecordCodec.decode(buffer, valid.length - 1))
                .isInstanceOf(IllegalArgumentException.class);
    }
}
