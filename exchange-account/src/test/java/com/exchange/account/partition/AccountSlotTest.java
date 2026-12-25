package com.exchange.account.partition;

import static org.assertj.core.api.Assertions.assertThat;

import com.exchange.account.AccountResult;
import org.junit.jupiter.api.Test;

class AccountSlotTest {

    private final AccountSlot slot = new AccountSlot(1L, 4);

    @Test
    void freezeOnlyUsesBalanceAndHasNoPerOrderLimit() {
        slot.deposit(0, 10_000L);

        // 过往实现按订单保存冻结记录并限制 4096 条；现在只扣余额，不记录订单。
        for (int i = 1; i <= 10_000; i++) {
            assertThat(slot.freeze(0, 1L)).isEqualTo(AccountResult.OK);
        }
        assertThat(slot.available(0)).isZero();
        assertThat(slot.frozen(0)).isEqualTo(10_000L);

        assertThat(slot.freeze(0, 1L)).isEqualTo(AccountResult.INSUFFICIENT_FUNDS);
        assertThat(slot.available(0)).isZero();
        assertThat(slot.frozen(0)).isEqualTo(10_000L);
    }

    @Test
    void releaseUsesCallerProvidedAmountAndOnlyFailsOnInsufficientFrozen() {
        slot.deposit(0, 1_000L);
        assertThat(slot.freeze(0, 400L)).isEqualTo(AccountResult.OK);

        assertThat(slot.release(0, 250L)).isEqualTo(AccountResult.OK);
        assertThat(slot.available(0)).isEqualTo(850L);
        assertThat(slot.frozen(0)).isEqualTo(150L);

        assertThat(slot.release(0, 200L)).isEqualTo(AccountResult.INSUFFICIENT_FUNDS);
        assertThat(slot.available(0)).isEqualTo(850L);
        assertThat(slot.frozen(0)).isEqualTo(150L);

        assertThat(slot.release(0, 150L)).isEqualTo(AccountResult.OK);
        assertThat(slot.available(0)).isEqualTo(1_000L);
        assertThat(slot.frozen(0)).isZero();
    }

    @Test
    void settlementDebitsFrozenAndCreditsAvailable() {
        slot.deposit(0, 100L);       // base
        slot.deposit(1, 10_000L);    // quote
        assertThat(slot.freeze(1, 1_500L)).isEqualTo(AccountResult.OK);

        assertThat(slot.debitFrozen(1, 1_500L)).isEqualTo(AccountResult.OK);
        slot.credit(0, 15L);

        assertThat(slot.available(1)).isEqualTo(8_500L);
        assertThat(slot.frozen(1)).isZero();
        assertThat(slot.available(0)).isEqualTo(115L);
        assertThat(slot.debitFrozen(1, 1L)).isEqualTo(AccountResult.INSUFFICIENT_FUNDS);
        slot.assertInvariants();
    }
}
