package com.exchange.common.money;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import org.junit.jupiter.api.Test;

class AmountsTest {

    private static final int PRICE_SCALE = 2;
    private static final int BASE_SCALE = 8;
    private static final int QUOTE_SCALE = 6;

    @Test
    void floorAndCeilDifferByOneAtNonWholeUnit() {
        // 0.01 × 0.00010001 = 0.0000010001 -> floor 1, ceil 2
        assertThat(Amounts.floorAmount(1L, 10_001L, PRICE_SCALE, BASE_SCALE, QUOTE_SCALE))
                .isEqualTo(1L);
        assertThat(Amounts.ceilAmount(1L, 10_001L, PRICE_SCALE, BASE_SCALE, QUOTE_SCALE))
                .isEqualTo(2L);
    }

    @Test
    void floorIsZeroForDustQuantityWhileCeilFreezesOneUnit() {
        // 0.01 × 0.00000001 = 1e-10 -> floor 0（微尘）
        assertThat(Amounts.floorAmount(1L, 1L, PRICE_SCALE, BASE_SCALE, QUOTE_SCALE))
                .isZero();
        assertThat(Amounts.ceilAmount(1L, 1L, PRICE_SCALE, BASE_SCALE, QUOTE_SCALE))
                .isEqualTo(1L);
    }

    @Test
    void zeroNetScaleMatchesRawProduct() {
        assertThat(Amounts.floorAmount(1_000_000L, 100_000_000L, 2, 8, 10))
                .isEqualTo(100_000_000_000_000L);
        assertThat(Amounts.ceilAmount(1_000_000L, 100_000_000L, 2, 8, 10))
                .isEqualTo(100_000_000_000_000L);
        assertThat(Amounts.maxQuantityForBudget(
                15_000_000_000_000_000L, 1_000_000L, 2, 8, 10))
                .isEqualTo(15_000_000_000L);
    }

    @Test
    void maxQuantityForBudgetStopsBeforeOverspending() {
        // 1 BTC @ 10000 USDT = 10^10 quote raw; budget 10^10 buys 1 BTC.
        long qty = Amounts.maxQuantityForBudget(
                10_000_000_000L, 1_000_000L, PRICE_SCALE, BASE_SCALE, QUOTE_SCALE);
        assertThat(qty).isEqualTo(100_000_000L);
        assertThat(Amounts.floorAmount(
                1_000_000L, qty, PRICE_SCALE, BASE_SCALE, QUOTE_SCALE))
                .isLessThanOrEqualTo(10_000_000_000L);

        assertThat(Amounts.maxQuantityForBudget(
                1L, 1_000_000L, PRICE_SCALE, BASE_SCALE, QUOTE_SCALE)).isZero();
    }

    @Test
    void floorAveragePriceInvertsFloorAmountWithScales() {
        // price=10000 (100.00), qty=100_000_000 (1 BTC) -> amount=100_000_000 (100 USDT)
        assertThat(Amounts.floorAveragePrice(
                100_000_000L, 100_000_000L, PRICE_SCALE, BASE_SCALE, QUOTE_SCALE))
                .isEqualTo(10_000L);
        // 累计两笔 1@100.00 + 1@200.00 -> 均价 150.00
        long amountA = Amounts.floorAmount(1_000_000L, 100_000_000L,
                PRICE_SCALE, BASE_SCALE, QUOTE_SCALE);
        long amountB = Amounts.floorAmount(2_000_000L, 100_000_000L,
                PRICE_SCALE, BASE_SCALE, QUOTE_SCALE);
        assertThat(Amounts.floorAveragePrice(
                amountA + amountB, 200_000_000L, PRICE_SCALE, BASE_SCALE, QUOTE_SCALE))
                .isEqualTo(1_500_000L);
        assertThat(Amounts.floorAveragePrice(0L, 1L, 0, 0, 0)).isZero();
        assertThat(Amounts.floorAveragePrice(1L, 0L, 0, 0, 0)).isZero();
    }

    @Test
    void rejectsInvalidInputs() {
        assertThatThrownBy(() -> Amounts.floorAmount(0L, 1L, 0, 0, 0))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> Amounts.ceilAmount(1L, 0L, 0, 0, 0))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> Amounts.floorAmount(1L, 1L, 19, 0, 0))
                .isInstanceOf(IllegalArgumentException.class);
    }
}
