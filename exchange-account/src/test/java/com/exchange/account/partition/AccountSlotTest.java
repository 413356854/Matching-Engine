package com.exchange.account.partition;

import static org.assertj.core.api.Assertions.assertThat;

import com.exchange.account.AccountResult;
import com.exchange.account.settlement.LegType;
import org.junit.jupiter.api.Test;

class AccountSlotTest {

    private final AccountSlot slot = new AccountSlot(1L, 4, 16, 64);

    @Test
    void freezeIsIdempotentAndReleasesRemaining() {
        slot.deposit(0, 1_000L);
        assertThat(slot.freeze(10L, 100L, 0, 400L)).isEqualTo(AccountResult.OK);
        assertThat(slot.available(0)).isEqualTo(600L);
        assertThat(slot.frozen(0)).isEqualTo(400L);

        assertThat(slot.freeze(10L, 100L, 0, 400L)).isEqualTo(AccountResult.DUPLICATE);
        assertThat(slot.frozen(0)).isEqualTo(400L);

        assertThat(slot.releaseOrder(10L)).isEqualTo(AccountResult.OK);
        assertThat(slot.available(0)).isEqualTo(1_000L);
        assertThat(slot.frozen(0)).isZero();
        assertThat(slot.releaseOrder(10L)).isEqualTo(AccountResult.UNKNOWN_ORDER);
    }

    @Test
    void insufficientFundsAndDuplicateOrderFreezeAreRejected() {
        slot.deposit(0, 100L);
        assertThat(slot.freeze(11L, 111L, 0, 200L)).isEqualTo(AccountResult.INSUFFICIENT_FUNDS);
        assertThat(slot.freeze(11L, 111L, 0, 100L)).isEqualTo(AccountResult.OK);
        assertThat(slot.freeze(11L, 112L, 0, 10L)).isEqualTo(AccountResult.INVALID);
    }

    @Test
    void settlementLegsConsumeFrozenAndCreditAvailable() {
        slot.deposit(0, 1_000L); // base
        slot.deposit(1, 10_000L); // quote
        assertThat(slot.freeze(20L, 200L, 1, 1_500L)).isEqualTo(AccountResult.OK); // buy freezes quote

        // buyer: quote debit 1500, base credit 15
        assertThat(slot.settleLeg(900L, LegType.BUY_QUOTE_DEBIT, 20L, 1, 1_500L)).isEqualTo(AccountResult.OK);
        assertThat(slot.settleLeg(900L, LegType.BUY_BASE_CREDIT, 20L, 0, 15L)).isEqualTo(AccountResult.OK);
        assertThat(slot.available(1)).isEqualTo(8_500L);
        assertThat(slot.frozen(1)).isZero();
        assertThat(slot.available(0)).isEqualTo(1_015L);

        // duplicate legs are idempotent
        assertThat(slot.settleLeg(900L, LegType.BUY_QUOTE_DEBIT, 20L, 1, 1_500L))
                .isEqualTo(AccountResult.DUPLICATE);
        assertThat(slot.settleLeg(900L, LegType.BUY_BASE_CREDIT, 20L, 0, 15L))
                .isEqualTo(AccountResult.DUPLICATE);
        slot.assertInvariants();
    }

    @Test
    void settlementRequiresEnoughFrozenAndKnownOrder() {
        slot.deposit(1, 1_000L);
        assertThat(slot.settleLeg(901L, LegType.BUY_QUOTE_DEBIT, 30L, 1, 100L))
                .isEqualTo(AccountResult.UNKNOWN_ORDER);
        assertThat(slot.freeze(30L, 300L, 1, 100L)).isEqualTo(AccountResult.OK);
        assertThat(slot.settleLeg(902L, LegType.BUY_QUOTE_DEBIT, 30L, 1, 101L))
                .isEqualTo(AccountResult.INSUFFICIENT_FROZEN);
        assertThat(slot.settleLeg(903L, LegType.BUY_QUOTE_DEBIT, 30L, 0, 50L))
                .isEqualTo(AccountResult.INVALID); // wrong asset
    }

    @Test
    void partialSettlementKeepsRemainingFrozenThenRelease() {
        slot.deposit(1, 1_000L);
        assertThat(slot.freeze(40L, 400L, 1, 400L)).isEqualTo(AccountResult.OK);
        assertThat(slot.settleLeg(904L, LegType.BUY_QUOTE_DEBIT, 40L, 1, 150L)).isEqualTo(AccountResult.OK);
        assertThat(slot.frozen(1)).isEqualTo(250L);
        assertThat(slot.releaseOrder(40L)).isEqualTo(AccountResult.OK);
        assertThat(slot.available(1)).isEqualTo(850L);
        assertThat(slot.frozen(1)).isZero();
    }

    @Test
    void capacityIsReported() {
        AccountSlot tiny = new AccountSlot(2L, 4, 1, 8);
        tiny.deposit(0, 10_000L);
        assertThat(tiny.freeze(1L, 1L, 0, 10L)).isEqualTo(AccountResult.OK);
        assertThat(tiny.freeze(2L, 2L, 0, 10L)).isEqualTo(AccountResult.CAPACITY);
        assertThat(tiny.available(0)).isEqualTo(9_990L);
    }
}