package com.exchange.common.rpc;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.exchange.common.market.MarketDataTick;
import org.junit.jupiter.api.Test;

class MarketDataTickCodecTest {

    private static MarketDataTick tick() {
        return new MarketDataTick(
                1, 1_700_000_000_123_000L,
                100L, 102L, 99L, 101L,
                15L, 1_502L, 4);
    }

    @Test
    void roundTripsAllTickFieldsAndSlot() {
        MarketDataTick tick = tick();

        byte[] payload = MarketDataTickCodec.encode(1, tick);

        assertThat(payload).hasSize(MarketDataTickCodec.MESSAGE_LENGTH);
        assertThat(MarketDataTickCodec.isTick(payload)).isTrue();
        MarketDataTickCodec.Decoded decoded = MarketDataTickCodec.decode(payload);
        assertThat(decoded.slot()).isEqualTo(1);
        assertThat(decoded.tick()).isEqualTo(tick);
    }

    @Test
    void rejectsInvalidAndCorruptedMessages() {
        assertThatThrownBy(() -> MarketDataTickCodec.decode(null))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> MarketDataTickCodec.decode(new byte[4]))
                .isInstanceOf(IllegalArgumentException.class);

        byte[] payload = MarketDataTickCodec.encode(0, tick());
        byte[] wrongMagic = payload.clone();
        wrongMagic[0] ^= 1;
        assertThatThrownBy(() -> MarketDataTickCodec.decode(wrongMagic))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("magic");
        byte[] wrongVersion = payload.clone();
        wrongVersion[5] = 2;
        assertThatThrownBy(() -> MarketDataTickCodec.decode(wrongVersion))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("version");
        byte[] truncated = java.util.Arrays.copyOf(payload, payload.length - 1);
        assertThatThrownBy(() -> MarketDataTickCodec.decode(truncated))
                .isInstanceOf(IllegalArgumentException.class);
        byte[] extra = new byte[payload.length + 1];
        System.arraycopy(payload, 0, extra, 0, payload.length);
        assertThatThrownBy(() -> MarketDataTickCodec.decode(extra))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void rejectsInvalidTickValuesAndOhlcOrdering() {
        MarketDataTick valid = tick();
        assertThatThrownBy(() -> MarketDataTickCodec.encode(-1, valid))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> MarketDataTickCodec.encode(0, null))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> MarketDataTickCodec.encode(0, new MarketDataTick(
                0, valid.timestampMicros(), 100L, 100L, 100L, 100L, 1L, 100L, 1)))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> MarketDataTickCodec.encode(0, new MarketDataTick(
                1, valid.timestampMicros(), 100L, 99L, 101L, 100L, 1L, 100L, 1)))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("OHLC");
        assertThatThrownBy(() -> MarketDataTickCodec.encode(0, new MarketDataTick(
                1, valid.timestampMicros(), 100L, 100L, 100L, 100L, 0L, 100L, 1)))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> MarketDataTickCodec.encode(0, new MarketDataTick(
                1, valid.timestampMicros(), 100L, 100L, 100L, 100L, 1L, 100L, 0)))
                .isInstanceOf(IllegalArgumentException.class);
    }
}
