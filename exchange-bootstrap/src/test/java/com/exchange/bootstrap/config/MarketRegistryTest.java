package com.exchange.bootstrap.config;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.List;
import org.junit.jupiter.api.Test;

class MarketRegistryTest {

    @Test
    void registersBtcAndEthPairsWithStableIds() {
        MarketRegistry market = MarketRegistry.of(
                MarketRegistry.DEFAULT_ACCOUNTS, MarketRegistry.DEFAULT_SYMBOLS);

        assertThat(market.accountCount()).isEqualTo(3);
        assertThat(market.accountId("BTC")).isZero();
        assertThat(market.accountId("usdt")).isEqualTo(1);
        assertThat(market.accountId("ETH")).isEqualTo(2);
        assertThat(market.accountId("DOGE")).isNegative();

        assertThat(market.symbolIds()).containsExactly(1, 2);
        assertThat(market.symbolId("BTC-USDT")).isEqualTo(1);
        assertThat(market.symbolId("btc/usdt")).isEqualTo(1);
        assertThat(market.symbolId("eth-usdt")).isEqualTo(2);
        assertThat(market.symbolId("ETH-USDT")).isEqualTo(2);
        assertThat(market.symbolId("SOL-USDT")).isNegative();

        assertThat(market.symbolName(1)).isEqualTo("BTC-USDT");
        assertThat(market.baseAccount(2)).isEqualTo("ETH");
        assertThat(market.quoteAccount(2)).isEqualTo("USDT");
        assertThat(market.baseAccountId(1)).isZero();
        assertThat(market.quoteAccountId(1)).isEqualTo(1);
        assertThat(market.baseAccountId(2)).isEqualTo(2);
        assertThat(market.quoteAccountId(2)).isEqualTo(1);
    }

    @Test
    void rejectsUnregisteredOrDuplicateEntries() {
        assertThatThrownBy(() -> MarketRegistry.of(
                List.of("BTC", "USDT"), List.of("BTC-DOGE")))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("unregistered account");
        assertThatThrownBy(() -> MarketRegistry.of(
                List.of("BTC", "BTC"), List.of("BTC-USDT")))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("duplicate account");
        assertThatThrownBy(() -> MarketRegistry.of(
                List.of("BTC", "USDT"), List.of("BTC-USDT", "BTC-USDT")))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("duplicate symbol");
        assertThatThrownBy(() -> MarketRegistry.of(
                List.of("BTC", "USDT"), List.of("BTCUSDT")))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("invalid symbol");
        assertThatThrownBy(() -> MarketRegistry.of(List.of(), List.of("BTC-USDT")))
                .isInstanceOf(IllegalArgumentException.class);
    }
}
