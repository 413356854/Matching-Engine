package com.exchange.account.partition;

import static org.assertj.core.api.Assertions.assertThat;

import com.exchange.account.AccountResult;
import org.junit.jupiter.api.Test;

class AccountEngineSettlementTest {

    private static final int BASE = 0;
    private static final int QUOTE = 1;

    private final AccountEngine engine = new AccountEngine(2, 4);

    AccountEngineSettlementTest() {
        engine.deposit(101L, QUOTE, 1_000_000L); // buyer
        engine.deposit(202L, BASE, 100L);        // seller
    }

    @Test
    void explicitTwoAccountSettlementConservesAccounts() {
        assertThat(engine.freeze(101L, 1L, QUOTE, 1_000L)).isEqualTo(AccountResult.OK);
        assertThat(engine.freeze(202L, 2L, BASE, 10L)).isEqualTo(AccountResult.OK);

        long initialQuote = engine.total(QUOTE);
        long initialBase = engine.total(BASE);

        assertThat(engine.settle(101L, 900L, 1L, QUOTE, 1_000L, BASE, 10L))
                .isEqualTo(AccountResult.OK);
        assertThat(engine.settle(202L, 900L, 2L, BASE, 10L, QUOTE, 1_000L))
                .isEqualTo(AccountResult.OK);

        assertThat(engine.account(101L).available(QUOTE)).isEqualTo(999_000L);
        assertThat(engine.account(101L).available(BASE)).isEqualTo(10L);
        assertThat(engine.account(202L).available(BASE)).isEqualTo(90L);
        assertThat(engine.account(202L).available(QUOTE)).isEqualTo(1_000L);
        assertThat(engine.total(QUOTE)).isEqualTo(initialQuote);
        assertThat(engine.total(BASE)).isEqualTo(initialBase);
        engine.assertInvariants();

        // 没有订单/成交幂等集合：再次扣冻结只会因余额不足被拒绝，不会返回 UNKNOWN_ORDER。
        assertThat(engine.settle(101L, 900L, 1L, QUOTE, 1_000L, BASE, 10L))
                .isEqualTo(AccountResult.INSUFFICIENT_FUNDS);
        assertThat(engine.account(101L).frozen(QUOTE)).isZero();
    }

    @Test
    void partialFillKeepsRemainderUntilCallerReleasesIt() {
        engine.freeze(101L, 10L, QUOTE, 1_000L);
        engine.freeze(202L, 20L, BASE, 10L);

        assertThat(engine.settle(101L, 901L, 10L, QUOTE, 400L, BASE, 4L))
                .isEqualTo(AccountResult.OK);
        assertThat(engine.settle(202L, 901L, 20L, BASE, 4L, QUOTE, 400L))
                .isEqualTo(AccountResult.OK);

        assertThat(engine.account(101L).frozen(QUOTE)).isEqualTo(600L);
        assertThat(engine.account(202L).frozen(BASE)).isEqualTo(6L);
        assertThat(engine.account(101L).available(BASE)).isEqualTo(4L);
        assertThat(engine.account(202L).available(QUOTE)).isEqualTo(400L);

        assertThat(engine.release(101L, 10L, QUOTE, 600L)).isEqualTo(AccountResult.OK);
        assertThat(engine.release(202L, 20L, BASE, 6L)).isEqualTo(AccountResult.OK);
        assertThat(engine.account(101L).available(QUOTE)).isEqualTo(999_600L);
        assertThat(engine.account(202L).available(BASE)).isEqualTo(96L);
        assertThat(engine.account(101L).frozen(QUOTE)).isZero();
        assertThat(engine.account(202L).frozen(BASE)).isZero();
        assertThat(engine.total(QUOTE)).isEqualTo(1_000_000L);
        assertThat(engine.total(BASE)).isEqualTo(100L);
    }

    @Test
    void insufficientFrozenStopsSettlementWithoutCrediting() {
        engine.freeze(101L, 30L, QUOTE, 100L);
        engine.freeze(202L, 40L, BASE, 10L);

        assertThat(engine.settle(101L, 902L, 30L, QUOTE, 200L, BASE, 2L))
                .isEqualTo(AccountResult.INSUFFICIENT_FUNDS);
        assertThat(engine.account(101L).available(BASE)).isZero();
        assertThat(engine.account(202L).available(QUOTE)).isZero();
    }

    @Test
    void accountsAreIndependentAcrossAccounts() {
        AccountEngine multi = new AccountEngine(4, 1);
        multi.deposit(303L, 2, 500L);
        multi.deposit(303L, 3, 600L);
        assertThat(multi.freeze(303L, 50L, 3, 200L)).isEqualTo(AccountResult.OK);
        assertThat(multi.account(303L).available(2)).isEqualTo(500L);
        assertThat(multi.account(303L).available(3)).isEqualTo(400L);
        assertThat(multi.account(303L).frozen(3)).isEqualTo(200L);
    }

    @Test
    void accountRegistryGrowsWithoutACapacityLimit() {
        AccountEngine growing = new AccountEngine(2, 1);
        for (long userId = 1; userId <= 40; userId++) {
            growing.deposit(userId, 0, 1L);
        }
        assertThat(growing.userCount()).isEqualTo(40);
        assertThat(growing.account(40L).available(0)).isEqualTo(1L);
    }
}
