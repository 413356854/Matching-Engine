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
    private final List<Long> eventIds = new ArrayList<>();
    private final List<Long> timestamps = new ArrayList<>();

    private final FundsFlowSink sink = (eventId, userId, accountId, op, orderId, tradeId,
                                        amount, availableAfter, frozenAfter, occurredAtMicros) -> {
        flows.add(opName(op) + ":" + userId + ":" + accountId + ":" + amount
                + ":avail=" + availableAfter + ":frozen=" + frozenAfter);
        eventIds.add(eventId);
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
        assertThat(eventIds).containsExactly(1L, 2L);
        assertThat(engine.eventSequence()).isEqualTo(2L);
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
        eventIds.clear();
        assertThat(engine.settle(101L, 1L, 1_001L, 1, 1_001L, 0, 10L))
                .isEqualTo(AccountResult.INSUFFICIENT_FUNDS);
        assertThat(flows).isEmpty();
        // 失败的结算不产生流水，也不推进流水序号。
        assertThat(eventIds).isEmpty();
        assertThat(engine.eventSequence()).isEqualTo(8L);
        engine.assertInvariants();
    }

    @Test
    void eventIdCarriesAccountSlotAndSurvivesRestoreEvenWithNoopSink() {
        List<Long> slot7EventIds = new ArrayList<>();
        FundsFlowSink capturing = (eventId, userId, accountId, op, orderId, tradeId,
                                   amount, availableAfter, frozenAfter, occurredAtMicros) ->
                slot7EventIds.add(eventId);
        AccountEngine engine = new AccountEngine(2, 1, 7, capturing);
        engine.deposit(101L, 1, 1_000L);            // 1
        engine.freeze(101L, 11L, 1, 400L);          // 2
        assertThat(engine.freeze(101L, 12L, 1, 10_000L))
                .isEqualTo(AccountResult.INSUFFICIENT_FUNDS);
        assertThat(engine.settle(101L, 5L, 11L, 1, 100L, 0, 10L))
                .isEqualTo(AccountResult.OK);       // 3, 4
        assertThat(slot7EventIds).containsExactly(
                (7L << 48) | 1L, (7L << 48) | 2L, (7L << 48) | 3L, (7L << 48) | 4L);

        // NOOP 出口（备份/回放模式）下序号同样推进，失败命令不推进。
        AccountEngine noop = new AccountEngine(2, 1, 7, FundsFlowSink.NOOP);
        noop.deposit(101L, 1, 1_000L);
        noop.freeze(101L, 11L, 1, 400L);
        assertThat(noop.freeze(101L, 12L, 1, 10_000L))
                .isEqualTo(AccountResult.INSUFFICIENT_FUNDS);
        noop.settle(101L, 5L, 11L, 1, 100L, 0, 10L);
        assertThat(noop.eventSequence()).isEqualTo(4L);

        // 备份恢复后从持久化水位继续编号，eventId 不重复。
        List<Long> restoredEventIds = new ArrayList<>();
        AccountEngine restored = new AccountEngine(2, 1, 7,
                (eventId, userId, accountId, op, orderId, tradeId,
                 amount, availableAfter, frozenAfter, occurredAtMicros) ->
                        restoredEventIds.add(eventId));
        restored.restoreStates(noop.exportStates(), noop.eventSequence());
        assertThat(restored.eventSequence()).isEqualTo(4L);
        restored.deposit(101L, 1, 50L);
        restored.release(101L, 11L, 1, 100L);
        assertThat(restoredEventIds).containsExactly(
                (7L << 48) | 5L, (7L << 48) | 6L);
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
