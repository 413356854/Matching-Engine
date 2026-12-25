package com.exchange.websocket.service;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.List;
import org.junit.jupiter.api.Test;

class SymbolDirectoryTest {

    private final SymbolDirectory symbols =
            SymbolDirectory.fromNames(List.of("BTC-USDT", "ETH-USDT"));

    @Test
    void resolvesSymbolsIgnoringCaseAndSeparators() {
        assertThat(symbols.resolve("BTC-USDT")).isEqualTo(1);
        assertThat(symbols.resolve("btc-usdt")).isEqualTo(1);
        assertThat(symbols.resolve("BTCUSDT")).isEqualTo(1);
        assertThat(symbols.resolve("btc/usdt")).isEqualTo(1);
        assertThat(symbols.resolve("BTC_USDT")).isEqualTo(1);
        assertThat(symbols.resolve("ETH-USDT")).isEqualTo(2);
        assertThat(symbols.resolve("NOPE")).isNull();
        assertThat(symbols.resolve(" ")).isNull();
    }

    @Test
    void returnsCanonicalNamesAndIdsInOrder() {
        assertThat(symbols.name(1)).isEqualTo("BTC-USDT");
        assertThat(symbols.name(2)).isEqualTo("ETH-USDT");
        assertThat(symbols.name(3)).isNull();
        assertThat(symbols.symbolIds()).containsExactly(1, 2);
        assertThat(symbols.size()).isEqualTo(2);
    }
}
