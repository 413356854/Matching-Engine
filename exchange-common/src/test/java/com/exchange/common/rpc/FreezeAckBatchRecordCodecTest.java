package com.exchange.common.rpc;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.List;
import org.junit.jupiter.api.Test;

class FreezeAckBatchRecordCodecTest {

    @Test
    void roundTripKeepsSlotLastSequenceAndConsumedCount() {
        byte[] encoded = FreezeAckBatchRecordCodec.encode(1, 42L, 7);
        assertThat(encoded).hasSize(FreezeAckBatchRecordCodec.LENGTH);
        assertThat(FreezeAckBatchRecordCodec.isRecord(encoded)).isTrue();

        FreezeAckBatchRecordCodec.Record record =
                FreezeAckBatchRecordCodec.decode(encoded);
        assertThat(record.slot()).isEqualTo(1);
        assertThat(record.sequence()).isEqualTo(42L);
        assertThat(record.consumedCount()).isEqualTo(7);
    }

    @Test
    void zeroConsumedCountIsAcceptedAsWatermarkNeutralReplayMarker() {
        byte[] encoded = FreezeAckBatchRecordCodec.encode(
                1, 42L, FreezeAckBatchRecordCodec.WATERMARK_NEUTRAL_COUNT);
        FreezeAckBatchRecordCodec.Record record =
                FreezeAckBatchRecordCodec.decode(encoded);
        assertThat(record.consumedCount()).isZero();
        assertThat(record.slot()).isEqualTo(1);
        assertThat(record.sequence()).isEqualTo(42L);
    }

    @Test
    void roundTripsPerAccountOrderApplied() {
        List<FreezeAckBatchRecordCodec.OrderApplied> applied = List.of(
                new FreezeAckBatchRecordCodec.OrderApplied(0, 11L, 12L),
                new FreezeAckBatchRecordCodec.OrderApplied(1, 21L, 22L));
        byte[] encoded = FreezeAckBatchRecordCodec.encode(1, 42L, 7, applied);
        FreezeAckBatchRecordCodec.Record record =
                FreezeAckBatchRecordCodec.decode(encoded);
        assertThat(record.slot()).isEqualTo(1);
        assertThat(record.sequence()).isEqualTo(42L);
        assertThat(record.consumedCount()).isEqualTo(7);
        assertThat(record.orderApplied()).containsExactlyElementsOf(applied);
    }

    @Test
    void isRecordDistinguishesOrderIngressAndOtherBatchRecords() {
        byte[] freezeAck = OrderIngressCodec.encodeFreezeAck(
                1L, 1L, 101L, 1, (byte) 0, 1);
        assertThat(FreezeAckBatchRecordCodec.isRecord(freezeAck)).isFalse();
        byte[] freezeRecord = FreezeBatchRecordCodec.encode(1, 1L, 1);
        assertThat(FreezeAckBatchRecordCodec.isRecord(freezeRecord)).isFalse();
        byte[] settleRecord = SettleBatchRecordCodec.encode(1, 1L, 1);
        assertThat(FreezeAckBatchRecordCodec.isRecord(settleRecord)).isFalse();
        assertThat(FreezeBatchRecordCodec.isRecord(
                FreezeAckBatchRecordCodec.encode(1, 1L, 1))).isFalse();
        assertThat(FreezeAckBatchRecordCodec.isRecord(new byte[2])).isFalse();
        assertThat(FreezeAckBatchRecordCodec.isRecord(null)).isFalse();
    }

    @Test
    void rejectsInvalidFieldsAndMalformedPayloads() {
        assertThatThrownBy(() -> FreezeAckBatchRecordCodec.encode(-1, 1L, 1))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> FreezeAckBatchRecordCodec.encode(0, -1L, 1))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> FreezeAckBatchRecordCodec.encode(0, 1L, -1))
                .isInstanceOf(IllegalArgumentException.class);

        byte[] valid = FreezeAckBatchRecordCodec.encode(0, 1L, 1);
        assertThatThrownBy(() -> FreezeAckBatchRecordCodec.decode(new byte[3]))
                .isInstanceOf(IllegalArgumentException.class);
        byte[] wrongMagic = valid.clone();
        wrongMagic[0] ^= 0x01;
        assertThat(FreezeAckBatchRecordCodec.isRecord(wrongMagic)).isFalse();
        assertThatThrownBy(() -> FreezeAckBatchRecordCodec.decode(wrongMagic))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("magic");
        byte[] wrongVersion = valid.clone();
        wrongVersion[4] = 0;
        wrongVersion[5] = 99;
        assertThatThrownBy(() -> FreezeAckBatchRecordCodec.decode(wrongVersion))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("version");
        byte[] extended = new byte[valid.length + 1];
        System.arraycopy(valid, 0, extended, 0, valid.length);
        assertThatThrownBy(() -> FreezeAckBatchRecordCodec.decode(extended))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("trailing");
    }
}
