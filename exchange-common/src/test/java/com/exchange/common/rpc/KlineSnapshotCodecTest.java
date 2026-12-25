package com.exchange.common.rpc;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.exchange.common.kline.KlineInterval;
import com.exchange.common.kline.KlineSnapshot;
import org.junit.jupiter.api.Test;

class KlineSnapshotCodecTest {

    @Test
    void roundTripsKlineSnapshot() {
        KlineSnapshot snapshot = new KlineSnapshot(
                2,
                KlineInterval.FIVE_MINUTES,
                1_766_301_600_000_000L,
                100L,
                105L,
                99L,
                104L,
                12L,
                1_228L,
                3L);

        byte[] encoded = KlineSnapshotCodec.encode(snapshot);
        assertThat(encoded).hasSize(KlineSnapshotCodec.MESSAGE_LENGTH);
        assertThat(KlineSnapshotCodec.isSnapshot(encoded)).isTrue();
        assertThat(KlineSnapshotCodec.decode(encoded)).isEqualTo(snapshot);
    }

    @Test
    void rejectsMalformedPayloads() {
        KlineSnapshot snapshot = new KlineSnapshot(
                1, KlineInterval.ONE_MINUTE, 60_000_000L,
                100L, 101L, 99L, 100L, 1L, 100L, 1L);
        byte[] encoded = KlineSnapshotCodec.encode(snapshot);

        assertThatThrownBy(() -> KlineSnapshotCodec.decode(null))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> KlineSnapshotCodec.decode(new byte[4]))
                .isInstanceOf(IllegalArgumentException.class);
        byte[] wrongMagic = encoded.clone();
        wrongMagic[0] = 0;
        assertThatThrownBy(() -> KlineSnapshotCodec.decode(wrongMagic))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("magic");
        byte[] badOrdinal = encoded.clone();
        badOrdinal[10] = 0x7F;
        badOrdinal[11] = 0x7F;
        assertThatThrownBy(() -> KlineSnapshotCodec.decode(badOrdinal))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("ordinal");
        assertThatThrownBy(() -> KlineSnapshotCodec.encode(
                new KlineSnapshot(1, KlineInterval.ONE_MINUTE, 60_000_000L,
                        100L, 90L, 95L, 100L, 1L, 100L, 1L)))
                .isInstanceOf(IllegalArgumentException.class);
    }
}
