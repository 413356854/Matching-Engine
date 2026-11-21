package com.me.shared.money;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.Random;
import org.junit.jupiter.api.Test;

/**
 * 金额换算（下单冻结 ceil / 撮合成交 floor / 市价买入预算）的核心约束。
 */
class AmountsTest {

    /** 与 BTC-USDT 演示配置一致：priceScale=2, base raw=8, quote raw=6。 */
    private static final int PRICE_SCALE = 2;
    private static final int BASE_RAW_SCALE = 8;
    private static final int QUOTE_RAW_SCALE = 6;

    /** amount = price × quantity / 10^4。 */
    private static final long DIVISOR = 10_000L;

    @Test
    void floorAndCeilDifferByOneAtNonWholeUnit() {
        long price = 10_001L;
        long quantity = 3L;

        assertEquals(3L, Amounts.floorAmount(price, quantity,
                PRICE_SCALE, BASE_RAW_SCALE, QUOTE_RAW_SCALE));
        assertEquals(4L, Amounts.ceilAmount(price, quantity,
                PRICE_SCALE, BASE_RAW_SCALE, QUOTE_RAW_SCALE));
    }

    @Test
    void floorAndCeilAgreeForWholeUnits() {
        long price = 5_000_000L;      // 50,000.00
        long quantity = 200_000_000L; // 2 BTC
        long expected = 100_000_000_000L;

        assertEquals(expected, Amounts.floorAmount(price, quantity,
                PRICE_SCALE, BASE_RAW_SCALE, QUOTE_RAW_SCALE));
        assertEquals(expected, Amounts.ceilAmount(price, quantity,
                PRICE_SCALE, BASE_RAW_SCALE, QUOTE_RAW_SCALE));
    }

    @Test
    void floorIsNeverAboveCeilAndBothBracketTheExactProduct() {
        Random random = new Random(20261122L);
        for (int i = 0; i < 2_000; i++) {
            long price = 1L + random.nextInt(2_000_000);
            long quantity = 1L + random.nextInt(2_000_000);
            long raw = price * quantity;

            long floor = Amounts.floorAmount(price, quantity,
                    PRICE_SCALE, BASE_RAW_SCALE, QUOTE_RAW_SCALE);
            long ceil = Amounts.ceilAmount(price, quantity,
                    PRICE_SCALE, BASE_RAW_SCALE, QUOTE_RAW_SCALE);

            assertTrue(floor <= ceil);
            assertTrue(floor * DIVISOR <= raw,
                    () -> "floor exceeds exact amount: " + price + " x " + quantity);
            assertTrue(raw <= ceil * DIVISOR,
                    () -> "ceil below exact amount: " + price + " x " + quantity);
            if (raw % DIVISOR == 0) {
                assertEquals(floor, ceil);
            } else {
                assertEquals(floor + 1, ceil);
            }
        }
    }

    @Test
    void maxQuantityForBudgetGuaranteesNextUnitExceedsBudget() {
        long price = 3_000L;
        long budget = 10_000L;

        long quantity = Amounts.maxQuantityForBudget(budget, price,
                PRICE_SCALE, BASE_RAW_SCALE, QUOTE_RAW_SCALE);

        assertTrue(quantity > 0);
        assertTrue(Amounts.ceilAmount(price, quantity,
                PRICE_SCALE, BASE_RAW_SCALE, QUOTE_RAW_SCALE) <= budget);
        assertTrue(Amounts.ceilAmount(price, quantity + 1,
                PRICE_SCALE, BASE_RAW_SCALE, QUOTE_RAW_SCALE) > budget);
    }

    @Test
    void maxQuantityForBudgetWithPositiveNetScale() {
        // netScale = 2 - 0 - 0 = 2；amount = price × quantity × 100。
        long quantity = Amounts.maxQuantityForBudget(1_000L, 3L, 0, 0, 2);

        assertEquals(3L, quantity);
        assertTrue(Amounts.floorAmount(3L, quantity, 0, 0, 2) <= 1_000L);
        assertTrue(Amounts.floorAmount(3L, quantity + 1, 0, 0, 2) > 1_000L);
    }

    @Test
    void budgetBelowOneUnitReturnsZero() {
        assertEquals(0L, Amounts.maxQuantityForBudget(0L, 10_000L,
                PRICE_SCALE, BASE_RAW_SCALE, QUOTE_RAW_SCALE));
        assertEquals(0L, Amounts.maxQuantityForBudget(1L, 20_000L,
                PRICE_SCALE, BASE_RAW_SCALE, QUOTE_RAW_SCALE));
        assertEquals(0L, Amounts.maxQuantityForBudget(1_000L, 0L,
                PRICE_SCALE, BASE_RAW_SCALE, QUOTE_RAW_SCALE));
    }

    @Test
    void dustQuantityFloorsToZeroButCeilFreezesOneUnit() {
        assertEquals(0L, Amounts.floorAmount(1L, 9_999L,
                PRICE_SCALE, BASE_RAW_SCALE, QUOTE_RAW_SCALE));
        assertEquals(1L, Amounts.ceilAmount(1L, 9_999L,
                PRICE_SCALE, BASE_RAW_SCALE, QUOTE_RAW_SCALE));
    }

    @Test
    void overflowAndInvalidInputsAreRejected() {
        assertThrows(ArithmeticException.class,
                () -> Amounts.floorAmount(Long.MAX_VALUE, 2L, 0, 0, 0));
        assertThrows(ArithmeticException.class,
                () -> Amounts.ceilAmount(Long.MAX_VALUE, 2L, 0, 0, 0));
        assertThrows(IllegalArgumentException.class,
                () -> Amounts.floorAmount(0L, 1L, 0, 0, 0));
        assertThrows(IllegalArgumentException.class,
                () -> Amounts.floorAmount(1L, 0L, 0, 0, 0));
        assertThrows(IllegalArgumentException.class,
                () -> Amounts.floorAmount(1L, 1L, 19, 0, 0));
    }
}
