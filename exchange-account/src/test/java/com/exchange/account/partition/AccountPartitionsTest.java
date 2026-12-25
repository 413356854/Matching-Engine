package com.exchange.account.partition;

import static org.assertj.core.api.Assertions.assertThat;

import com.exchange.account.AccountResult;
import org.junit.jupiter.api.Test;

class AccountPartitionsTest {

    private static final int BASE = 0;
    private static final int QUOTE = 1;
    private static final int SLOTS = 2;

    private final AccountPartitions partitions = new AccountPartitions(SLOTS, 2);

    AccountPartitionsTest() {
        partitions.deposit(101L, QUOTE, 1_000_000L); // slot 1 buyer
        partitions.deposit(202L, BASE, 100L);        // slot 0 seller
    }

    @Test
    void accountsAreIsolatedPerSlot() {
        assertThat(partitions.slotOf(101L)).isEqualTo(1);
        assertThat(partitions.slotOf(202L)).isEqualTo(0);
        assertThat(partitions.owns(1, 101L)).isTrue();
        assertThat(partitions.owns(0, 101L)).isFalse();
        assertThat(partitions.engine(0).userCount()).isEqualTo(1);
        assertThat(partitions.engine(1).userCount()).isEqualTo(1);
        assertThat(partitions.engine(0).account(202L).available(BASE)).isEqualTo(100L);
        assertThat(partitions.engine(1).account(101L).available(QUOTE)).isEqualTo(1_000_000L);
    }

    @Test
    void crossSlotSettlementIsTwoExplicitAccountCallsAndConservesFunds() {
        assertThat(partitions.freeze(101L, 1L, QUOTE, 1_000L)).isEqualTo(AccountResult.OK);
        assertThat(partitions.freeze(202L, 2L, BASE, 10L)).isEqualTo(AccountResult.OK);
        long initialQuote = partitions.total(QUOTE);

        assertThat(partitions.settle(101L, 900L, 1L, QUOTE, 1_000L, BASE, 10L))
                .isEqualTo(AccountResult.OK);
        assertThat(partitions.settle(202L, 900L, 2L, BASE, 10L, QUOTE, 1_000L))
                .isEqualTo(AccountResult.OK);

        assertThat(partitions.account(101L).available(QUOTE)).isEqualTo(999_000L);
        assertThat(partitions.account(101L).available(BASE)).isEqualTo(10L);
        assertThat(partitions.account(202L).available(BASE)).isEqualTo(90L);
        assertThat(partitions.account(202L).available(QUOTE)).isEqualTo(1_000L);
        assertThat(partitions.total(QUOTE)).isEqualTo(initialQuote);
        assertThat(partitions.total(BASE)).isEqualTo(100L);
        partitions.assertInvariants();

        // 无订单幂等：重复结算因为冻结余额已为 0，只返回余额不足。
        assertThat(partitions.settle(101L, 900L, 1L, QUOTE, 1_000L, BASE, 10L))
                .isEqualTo(AccountResult.INSUFFICIENT_FUNDS);
        assertThat(partitions.total(QUOTE)).isEqualTo(initialQuote);
        assertThat(partitions.total(BASE)).isEqualTo(100L);
    }

    @Test
    void releaseRoutesToTheOwningSlot() {
        partitions.freeze(101L, 10L, QUOTE, 500L);
        assertThat(partitions.release(101L, 10L, QUOTE, 500L)).isEqualTo(AccountResult.OK);
        assertThat(partitions.account(101L).frozen(QUOTE)).isZero();
        assertThat(partitions.account(101L).available(QUOTE)).isEqualTo(1_000_000L);
    }

    @Test
    void aggregateViewsSpanAllSlots() {
        partitions.deposit(303L, QUOTE, 500L);
        assertThat(partitions.userCount()).isEqualTo(3);
        assertThat(partitions.total(QUOTE)).isEqualTo(1_000_500L);
        partitions.assertInvariants();
    }
}
