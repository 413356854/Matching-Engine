package com.exchange.account.partition;

import static org.assertj.core.api.Assertions.assertThat;

import com.exchange.account.AccountResult;
import com.exchange.account.settlement.SymbolAssets;
import com.exchange.common.market.Side;
import org.junit.jupiter.api.Test;

class AccountEngineSettlementTest {

    private static final int BASE = 0;
    private static final int QUOTE = 1;
    private static final int SYMBOL = 1;

    private final SymbolAssets symbolAssets = new SymbolAssets(2, 2);
    private final AccountEngine engine = new AccountEngine(16, 2, 4, symbolAssets, 256, 4_096);

    AccountEngineSettlementTest() {
        symbolAssets.register(SYMBOL, BASE, QUOTE);
        engine.deposit(101L, QUOTE, 1_000_000L); // buyer
        engine.deposit(202L, BASE, 100L);        // seller
    }

    @Test
    void fullAndDuplicateSettlementKeepsConservation() {
        assertThat(engine.freezeForOrder(101L, 1L, 11L, SYMBOL, Side.BUY.code(), 100L, 10L))
                .isEqualTo(AccountResult.OK);
        assertThat(engine.freezeForOrder(202L, 2L, 22L, SYMBOL, Side.SELL.code(), 100L, 10L))
                .isEqualTo(AccountResult.OK);

        long initialQuote = engine.total(QUOTE);
        long initialBase = engine.total(BASE);

        assertThat(engine.settleTrade(
                900L, SYMBOL, 1L, 2L, 101L, 202L, 100L, 10L, Side.BUY.code()))
                .isEqualTo(AccountResult.OK);
        assertThat(engine.account(101L).available(QUOTE)).isEqualTo(999_000L);
        assertThat(engine.account(101L).available(BASE)).isEqualTo(10L);
        assertThat(engine.account(202L).available(BASE)).isEqualTo(90L);
        assertThat(engine.account(202L).available(QUOTE)).isEqualTo(1_000L);
        assertThat(engine.total(QUOTE)).isEqualTo(initialQuote);
        assertThat(engine.total(BASE)).isEqualTo(initialBase);
        engine.assertInvariants();

        // duplicate trade is idempotent (all legs duplicate -> success, no state change)
        assertThat(engine.settleTrade(
                900L, SYMBOL, 1L, 2L, 101L, 202L, 100L, 10L, Side.BUY.code()))
                .isEqualTo(AccountResult.OK);
        assertThat(engine.total(QUOTE)).isEqualTo(initialQuote);
        assertThat(engine.total(BASE)).isEqualTo(initialBase);
    }

    @Test
    void partialFillsConsumeFrozenAndReleaseReturnsRemainder() {
        engine.freezeForOrder(101L, 10L, 110L, SYMBOL, Side.BUY.code(), 100L, 10L);
        engine.freezeForOrder(202L, 20L, 220L, SYMBOL, Side.SELL.code(), 100L, 10L);

        assertThat(engine.settleTrade(
                901L, SYMBOL, 10L, 20L, 101L, 202L, 100L, 4L, Side.BUY.code()))
                .isEqualTo(AccountResult.OK);
        assertThat(engine.account(101L).frozen(QUOTE)).isEqualTo(600L);
        assertThat(engine.account(202L).frozen(BASE)).isEqualTo(6L);
        assertThat(engine.account(101L).available(BASE)).isEqualTo(4L);
        assertThat(engine.account(202L).available(QUOTE)).isEqualTo(400L);

        assertThat(engine.releaseOrder(101L, 10L)).isEqualTo(AccountResult.OK);
        assertThat(engine.releaseOrder(202L, 20L)).isEqualTo(AccountResult.OK);
        assertThat(engine.account(101L).available(QUOTE)).isEqualTo(999_600L);
        assertThat(engine.account(202L).available(BASE)).isEqualTo(96L);
        assertThat(engine.total(QUOTE)).isEqualTo(1_000_000L);
        assertThat(engine.total(BASE)).isEqualTo(100L);
    }

    @Test
    void insufficientFrozenRejectsSettlementWithoutCrediting() {
        engine.freezeForOrder(101L, 30L, 330L, SYMBOL, Side.BUY.code(), 100L, 1L); // freeze 100 quote
        engine.freezeForOrder(202L, 40L, 440L, SYMBOL, Side.SELL.code(), 100L, 10L); // freeze 10 base
        assertThat(engine.settleTrade(
                902L, SYMBOL, 30L, 40L, 101L, 202L, 100L, 2L, Side.BUY.code()))
                .isEqualTo(AccountResult.INSUFFICIENT_FROZEN);
        assertThat(engine.account(101L).available(BASE)).isZero();
        assertThat(engine.account(202L).available(QUOTE)).isZero();
    }

    @Test
    void sameAccountDifferentSymbolsAndRejectsUnknownSymbol() {
        SymbolAssets assets = new SymbolAssets(3, 4);
        assets.register(1, 0, 1);
        assets.register(2, 2, 3);
        AccountEngine multi = new AccountEngine(8, 4, 2, assets, 128, 1024);
        multi.deposit(500L, 1, 10_000L);
        multi.deposit(500L, 0, 1_000L);
        assertThat(multi.freezeForOrder(500L, 1L, 11L, 1, Side.BUY.code(), 100L, 5L))
                .isEqualTo(AccountResult.OK);
        assertThat(multi.freezeForOrder(500L, 2L, 12L, 2, Side.BUY.code(), 100L, 5L))
                .isEqualTo(AccountResult.INSUFFICIENT_FUNDS); // no quote deposit for asset 3
        assertThat(multi.freezeForOrder(500L, 3L, 13L, 9, Side.BUY.code(), 100L, 5L))
                .isEqualTo(AccountResult.INVALID); // unknown symbol
        assertThat(multi.account(500L).available(1)).isEqualTo(9_500L);
        assertThat(multi.account(500L).available(0)).isEqualTo(1_000L);
    }
}