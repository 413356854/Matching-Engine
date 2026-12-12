package com.exchange.account.balance;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import org.junit.jupiter.api.Test;

class AccountBalancesTest {

    @Test
    void depositFreezeUnfreezeAndCredit() {
        AccountBalances balances = new AccountBalances(4);
        balances.deposit(0, 1_000L);
        balances.deposit(1, 500L);
        assertThat(balances.available(0)).isEqualTo(1_000L);

        assertThat(balances.freeze(0, 300L)).isTrue();
        assertThat(balances.available(0)).isEqualTo(700L);
        assertThat(balances.frozen(0)).isEqualTo(300L);

        assertThat(balances.freeze(0, 800L)).isFalse();
        balances.unfreeze(0, 100L);
        assertThat(balances.available(0)).isEqualTo(800L);
        assertThat(balances.frozen(0)).isEqualTo(200L);

        assertThat(balances.debitFrozen(0, 150L)).isTrue();
        assertThat(balances.frozen(0)).isEqualTo(50L);
        assertThat(balances.debitFrozen(0, 100L)).isFalse();

        balances.credit(1, 250L);
        assertThat(balances.available(1)).isEqualTo(750L);
        balances.assertInvariants();
    }

    @Test
    void rejectsInvalidArgumentsAndOverflow() {
        AccountBalances balances = new AccountBalances(2);
        assertThatThrownBy(() -> balances.deposit(2, 1L)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> balances.deposit(0, 0L)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> balances.unfreeze(0, 1L)).isInstanceOf(IllegalStateException.class);
        balances.deposit(0, Long.MAX_VALUE);
        assertThatThrownBy(() -> balances.deposit(0, 1L)).isInstanceOf(ArithmeticException.class);
    }
}