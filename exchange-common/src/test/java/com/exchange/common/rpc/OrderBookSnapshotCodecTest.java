package com.exchange.common.rpc;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.exchange.common.market.OrderBookSnapshot;
import java.util.List;
import org.junit.jupiter.api.Test;

class OrderBookSnapshotCodecTest {

    @Test
    void roundTripsSnapshotWithBidsAndAsks() {
        OrderBookSnapshot snapshot = new OrderBookSnapshot(
                1, 42L, 1_700_000_000_000_000L,
                List.of(
                        new OrderBookSnapshot.Level(100L, 25L, 2),
                        new OrderBookSnapshot.Level(99L, 10L, 1)),
                List.of(
                        new OrderBookSnapshot.Level(101L, 30L, 3),
                        new OrderBookSnapshot.Level(102L, 5L, 1)));
        byte[] encoded = OrderBookSnapshotCodec.encode(1, snapshot);

        assertThat(OrderBookSnapshotCodec.isSnapshot(encoded)).isTrue();
        OrderBookSnapshotCodec.Decoded decoded = OrderBookSnapshotCodec.decode(encoded);
        assertThat(decoded.slot()).isEqualTo(1);
        assertThat(decoded.snapshot()).isEqualTo(snapshot);
        assertThat(decoded.snapshot().bestBid()).isEqualTo(100L);
        assertThat(decoded.snapshot().bestAsk()).isEqualTo(101L);
        assertThat(encoded).hasSize(
                OrderBookSnapshotCodec.HEADER_LENGTH
                        + 4 * OrderBookSnapshotCodec.LEVEL_LENGTH);
    }

    @Test
    void roundTripsEmptySnapshot() {
        OrderBookSnapshot snapshot = new OrderBookSnapshot(2, 0L, 123L, List.of(), List.of());
        byte[] encoded = OrderBookSnapshotCodec.encode(0, snapshot);

        OrderBookSnapshotCodec.Decoded decoded = OrderBookSnapshotCodec.decode(encoded);
        assertThat(decoded.slot()).isZero();
        assertThat(decoded.snapshot()).isEqualTo(snapshot);
        assertThat(decoded.snapshot().bestBid()).isNull();
        assertThat(decoded.snapshot().bestAsk()).isNull();
    }

    @Test
    void rejectsCorruptOrTruncatedPayloads() {
        OrderBookSnapshot snapshot = new OrderBookSnapshot(
                1, 1L, 1L,
                List.of(new OrderBookSnapshot.Level(100L, 10L, 1)),
                List.of());
        byte[] encoded = OrderBookSnapshotCodec.encode(0, snapshot);
        byte[] truncated = java.util.Arrays.copyOf(encoded, encoded.length - 1);
        byte[] wrongMagic = encoded.clone();
        wrongMagic[0] = 0;

        assertThatThrownBy(() -> OrderBookSnapshotCodec.decode(truncated))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("length");
        assertThatThrownBy(() -> OrderBookSnapshotCodec.decode(wrongMagic))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("magic");
        assertThatThrownBy(() -> OrderBookSnapshotCodec.decode(new byte[4]))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("too short");
    }
}
