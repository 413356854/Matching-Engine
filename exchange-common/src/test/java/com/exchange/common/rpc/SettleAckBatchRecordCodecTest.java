package com.exchange.common.rpc;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.List;
import org.junit.jupiter.api.Test;

class SettleAckBatchRecordCodecTest {

    @Test
    void roundTripsAndSortsMultipleOrderSlotAndMessageTypeEntries() {
        SettleAckBatchRecordCodec.Record record = new SettleAckBatchRecordCodec.Record(List.of(
                new SettleAckBatchRecordCodec.Entry(
                        1, SettleAckBatchRecordCodec.MsgType.FREEZE_ACK, 8L),
                new SettleAckBatchRecordCodec.Entry(
                        0, SettleAckBatchRecordCodec.MsgType.CANCEL, 5L),
                new SettleAckBatchRecordCodec.Entry(
                        0, SettleAckBatchRecordCodec.MsgType.FREEZE_ACK, 7L)));
        byte[] encoded = SettleAckBatchRecordCodec.encode(record);

        assertThat(encoded).hasSize(
                SettleAckBatchRecordCodec.HEADER_LENGTH
                        + 3 * SettleAckBatchRecordCodec.ENTRY_LENGTH);
        assertThat(SettleAckBatchRecordCodec.isRecord(encoded)).isTrue();
        SettleAckBatchRecordCodec.Record decoded = SettleAckBatchRecordCodec.decode(encoded);
        assertThat(decoded).isEqualTo(record);
        assertThat(decoded.entries()).extracting(
                        SettleAckBatchRecordCodec.Entry::orderSlot,
                        SettleAckBatchRecordCodec.Entry::msgType,
                        SettleAckBatchRecordCodec.Entry::sequence)
                .containsExactly(
                        org.assertj.core.groups.Tuple.tuple(
                                0, SettleAckBatchRecordCodec.MsgType.CANCEL, 5L),
                        org.assertj.core.groups.Tuple.tuple(
                                0, SettleAckBatchRecordCodec.MsgType.FREEZE_ACK, 7L),
                        org.assertj.core.groups.Tuple.tuple(
                                1, SettleAckBatchRecordCodec.MsgType.FREEZE_ACK, 8L));
    }

    @Test
    void rejectsDuplicateInvalidAndCorruptRecords() {
        assertThatThrownBy(() -> new SettleAckBatchRecordCodec.Record(List.of(
                new SettleAckBatchRecordCodec.Entry(
                        0, SettleAckBatchRecordCodec.MsgType.CANCEL, 1L),
                new SettleAckBatchRecordCodec.Entry(
                        0, SettleAckBatchRecordCodec.MsgType.CANCEL, 2L))))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("duplicate");
        assertThatThrownBy(() -> new SettleAckBatchRecordCodec.Entry(
                0, SettleAckBatchRecordCodec.MsgType.FREEZE_ACK, 0L))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("sequence");
        assertThatThrownBy(() -> new SettleAckBatchRecordCodec.Record(List.of()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("empty");

        byte[] valid = SettleAckBatchRecordCodec.encode(List.of(
                new SettleAckBatchRecordCodec.Entry(
                        1, SettleAckBatchRecordCodec.MsgType.FREEZE_ACK, 4L)));
        byte[] wrongMagic = valid.clone();
        wrongMagic[0] = 0;
        assertThat(SettleAckBatchRecordCodec.isRecord(wrongMagic)).isFalse();
        assertThatThrownBy(() -> SettleAckBatchRecordCodec.decode(wrongMagic))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("magic");
        byte[] wrongVersion = valid.clone();
        wrongVersion[5] = 0;
        assertThatThrownBy(() -> SettleAckBatchRecordCodec.decode(wrongVersion))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("version");
        assertThatThrownBy(() -> SettleAckBatchRecordCodec.decode(
                java.util.Arrays.copyOf(valid, valid.length - 1)))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("short");
    }
}
