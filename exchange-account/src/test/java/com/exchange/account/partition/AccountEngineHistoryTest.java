package com.exchange.account.partition;

import static org.assertj.core.api.Assertions.assertThat;

import com.exchange.account.AccountResult;
import com.exchange.account.FundsFlowSink;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;

/** 资金流水埋点：存入/冻结/结算（扣冻结 + 入账）/释放各产生一行。 */
class AccountEngineHistoryTest {

    private final List<String> flows = new ArrayList<>();
    private final List<Long> timestamps = new ArrayList<>();

    private final FundsFlowSink sink = (userId, accountId, op, orderId, tradeId,
                                        amount, availableAfter, frozenAfter, occurredAtMicros) -> {
        flows.add(opName(op) + ":" + userId + ":" + accountId + ":" + amount
                + ":avail=" + availableAfter + ":frozen=" + frozenAfter);
        timestamps.add(occurredAtMicros);
    };

    private final AccountEngine engine = new AccountEngine(2, 2, sink);

    private static String opName(byte op) {
        return switch (op) {
            case 1 -> "DEPOSIT";
            case 2 -> "FREEZE";
            case 3 -> "RELEASE";
            case 4 -> "SETTLE";
            default -> "?";
        };
    }

    @Test
    void depositAndFreezeEmitFlowsWithBalancesAfter() {
        engine.deposit(101L, 1, 10_000L);
        engine.freeze(101L, 1_001L, 1, 2_000L);

        assertThat(flows).containsExactly(
                "DEPOSIT:101:1:10000:avail=10000:frozen=0",
                "FREEZE:101:1:2000:avail=8000:frozen=2000");
    }

    @Test
    void settlementEmitsDebitAndCreditFlows() {
        engine.deposit(101L, 1, 10_000L);
        engine.deposit(202L, 0, 100L);
        engine.freeze(101L, 1_001L, 1, 2_000L);
        engine.freeze(202L, 1_002L, 0, 10L);

        assertThat(engine.settle(101L, 1L, 1_001L, 1, 1_000L, 0, 10L))
                .isEqualTo(AccountResult.OK);
        assertThat(engine.settle(202L, 1L, 1_002L, 0, 10L, 1, 1_000L))
                .isEqualTo(AccountResult.OK);

        assertThat(flows).filteredOn(flow -> flow.startsWith("SETTLE:")).hasSize(4);
        assertThat(flows).contains(
                "SETTLE:101:1:1000:avail=8000:frozen=1000",
                "SETTLE:101:0:10:avail=10:frozen=0",
                "SETTLE:202:0:10:avail=90:frozen=0",
                "SETTLE:202:1:1000:avail=1000:frozen=0");

        flows.clear();
        assertThat(engine.settle(101L, 1L, 1_001L, 1, 1_001L, 0, 10L))
                .isEqualTo(AccountResult.INSUFFICIENT_FUNDS);
        assertThat(flows).isEmpty();
        engine.assertInvariants();
    }

    @Test
    void settleUsesOneTimestampForDebitAndCreditFlows() {
        engine.deposit(101L, 1, 10_000L);
        engine.deposit(202L, 0, 100L);
        engine.freeze(101L, 1_001L, 1, 2_000L);
        engine.freeze(202L, 1_002L, 0, 10L);
        timestamps.clear();

        assertThat(engine.settle(101L, 1L, 1_001L, 1, 1_000L, 0, 10L))
                .isEqualTo(AccountResult.OK);

        assertThat(timestamps).hasSize(2);
        assertThat(timestamps.get(0)).isPositive().isEqualTo(timestamps.get(1));
    }

    @Test
    void releaseEmitsFlowOnlyForTheReleasedAmount() {
        engine.deposit(101L, 1, 10_000L);
        engine.freeze(101L, 1_001L, 1, 2_000L);
        engine.settle(101L, 1L, 1_001L, 1, 1_000L, 0, 10L);
        flows.clear();

        engine.release(101L, 1_001L, 1, 1_000L);

        assertThat(flows).containsExactly("RELEASE:101:1:1000:avail=9000:frozen=0");
    }
}
