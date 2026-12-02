package com.me.account;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.me.account.dto.AccountApplyResult;
import com.me.account.dto.FundsCommand;
import com.me.account.dto.TradeSettleResult;
import com.me.account.dto.TradeSettlementCommand;
import com.me.account.dto.TradeSettlementCommand.SettlementLeg;
import com.me.account.service.AccountSeqWatermarks;
import com.me.account.service.impl.AccountServiceImpl;
import com.me.shared.event.FundsLogType;
import java.util.List;
import java.util.UUID;
import org.junit.jupiter.api.Test;

/**
 * 账户热路径：冻结、成交双边结算、解冻、资金腿原子性。
 */
class AccountServiceImplTest {

    private static final long USER = 9_001L;
    private static final String BTC = "BTC";
    private static final String USDT = "USDT";
    private static final String SYMBOL = "BTC-USDT";

    private final AccountServiceImpl accounts =
            new AccountServiceImpl(new AccountSeqWatermarks());

    @Test
    void freezeThenSettleMovesFrozenQuoteToBase() {
        deposit(USER, USDT, 100_000L);

        assertTrue(accounts.apply(freeze("f1", USER, USDT, 100_000L)).success());

        TradeSettleResult settled = accounts.settle(settlement("s1",
                leg(USER, USDT, FundsLogType.TRADE_SETTLE_OUT, 100_000L),
                leg(USER, BTC, FundsLogType.TRADE_SETTLE_IN, 2L)));

        assertTrue(settled.success());
        assertEquals(2, settled.flowEvents().size());
        assertBalance(USER, USDT, 0L, 0L);
        assertBalance(USER, BTC, 2L, 0L);
    }

    @Test
    void insufficientAvailableRejectsFreezeWithoutChangingBalance() {
        deposit(USER, USDT, 50L);

        AccountApplyResult result = accounts.apply(freeze("f1", USER, USDT, 51L));

        assertFalse(result.success());
        assertEquals("INSUFFICIENT_AVAILABLE_BALANCE", result.reason());
        assertBalance(USER, USDT, 50L, 0L);
    }

    @Test
    void settlementIsAtomicAcrossLegs() {
        deposit(USER, USDT, 100L);
        deposit(USER, BTC, 1L);
        assertTrue(accounts.apply(freeze("f1", USER, USDT, 100L)).success());

        // 第一条腿会成功（冻结 USDT 100 -> 0）；第二条腿 BTC 冻结不足，整条命令必须不生效。
        TradeSettleResult result = accounts.settle(settlement("s1",
                leg(USER, USDT, FundsLogType.TRADE_SETTLE_OUT, 100L),
                leg(USER, BTC, FundsLogType.TRADE_SETTLE_OUT, 1L)));

        assertFalse(result.success());
        assertEquals("INSUFFICIENT_FROZEN_BALANCE", result.reason());
        assertBalance(USER, USDT, 0L, 100L);
        assertBalance(USER, BTC, 1L, 0L);
    }

    @Test
    void unfreezeRestoresAvailableBalance() {
        deposit(USER, USDT, 100L);
        assertTrue(accounts.apply(freeze("f1", USER, USDT, 60L)).success());

        TradeSettleResult result = accounts.settle(settlement("s1",
                leg(USER, USDT, FundsLogType.ORDER_UNFREEZE, 60L)));

        assertTrue(result.success());
        assertBalance(USER, USDT, 100L, 0L);
    }

    @Test
    void multiLegSettlementAccumulatesPreCheckAcrossSameAccountLegs() {
        deposit(USER, USDT, 100L);

        // 第二条腿必须看到第一条腿在 pre 上的 +50；如果每腿都从真实余额重新开始，
        // 第二条腿会按 100-120=-20 拒绝。
        TradeSettleResult result = accounts.settle(settlement("s1",
                leg(USER, USDT, FundsLogType.TRADE_SETTLE_IN, 50L),
                leg(USER, USDT, FundsLogType.FEE, 120L)));

        assertTrue(result.success());
        assertBalance(USER, USDT, 30L, 0L);
    }

    @Test
    void rejectedMultiLegDoesNotAffectLaterSettlement() {
        deposit(USER, USDT, 100L);
        TradeSettleResult rejected = accounts.settle(settlement("s1",
                leg(USER, USDT, FundsLogType.TRADE_SETTLE_IN, 10L),
                leg(USER, USDT, FundsLogType.FEE, 200L)));
        assertFalse(rejected.success());
        assertBalance(USER, USDT, 100L, 0L);

        // 上一条命令在 pre 上留下了 110；下一条命令必须先 resetPre 再预校验。
        TradeSettleResult ok = accounts.settle(settlement("s2",
                leg(USER, USDT, FundsLogType.TRADE_SETTLE_IN, 10L),
                leg(USER, USDT, FundsLogType.FEE, 50L)));
        assertTrue(ok.success());
        assertBalance(USER, USDT, 60L, 0L);
    }

    @Test
    void rejectedMultiLegDoesNotCreateAccounts() {
        TradeSettleResult rejected = accounts.settle(settlement("s1",
                leg(USER, USDT, FundsLogType.TRADE_SETTLE_IN, 10L),
                leg(USER, BTC, FundsLogType.TRADE_SETTLE_OUT, 1L)));

        assertFalse(rejected.success());
        assertTrue(accounts.listBalances(USER).isEmpty());
    }

    @Test
    void flowEventsTakeGlobalIncreasingIds() {
        AccountApplyResult deposit = accounts.apply(new FundsCommand(
                "dep-1", USER, USDT, FundsLogType.DEPOSIT, 100L, 0L));
        assertTrue(deposit.success());
        assertTrue(accounts.apply(freeze("f1", USER, USDT, 100L)).success());

        TradeSettleResult settled = accounts.settle(settlement("s1",
                leg(USER, USDT, FundsLogType.TRADE_SETTLE_OUT, 100L),
                leg(USER, BTC, FundsLogType.TRADE_SETTLE_IN, 2L)));

        assertTrue(settled.success());
        // 充值、冻结、两条结算腿依次从同一个全局流水号序列取号。
        assertEquals(1L, deposit.flowEvent().eventId());
        assertEquals(3L, settled.flowEvents().get(0).eventId());
        assertEquals(4L, settled.flowEvents().get(1).eventId());
    }

    @Test
    void withdrawOnlyConsumesAvailable() {
        deposit(USER, USDT, 100L);
        assertTrue(accounts.apply(new FundsCommand(
                "w1", USER, USDT, FundsLogType.WITHDRAW, 40L, 0L)).success());
        assertBalance(USER, USDT, 60L, 0L);

        assertFalse(accounts.apply(new FundsCommand(
                "w2", USER, USDT, FundsLogType.WITHDRAW, 61L, 0L)).success());
        assertBalance(USER, USDT, 60L, 0L);
    }

    private void deposit(long userId, String currency, long amount) {
        assertTrue(accounts.apply(new FundsCommand(
                "dep-" + UUID.randomUUID(), userId, currency,
                FundsLogType.DEPOSIT, amount, 0L)).success());
    }

    private static FundsCommand freeze(String requestId, long userId,
                                       String currency, long amount) {
        return new FundsCommand(requestId, userId, currency,
                FundsLogType.ORDER_FREEZE, amount, 0L, SYMBOL);
    }

    private static TradeSettlementCommand settlement(String requestId, SettlementLeg... legs) {
        return new TradeSettlementCommand(requestId, 0L, SYMBOL, 1L, 0L, List.of(legs));
    }

    private static SettlementLeg leg(long userId, String currency,
                                     FundsLogType logType, long amount) {
        return new SettlementLeg(userId, currency, logType, amount);
    }

    private void assertBalance(long userId, String currency,
                               long available, long frozen) {
        assertEquals(available, accounts.view(userId, currency).available(),
                () -> currency + " available");
        assertEquals(frozen, accounts.view(userId, currency).frozen(),
                () -> currency + " frozen");
    }
}
