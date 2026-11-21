package com.me.account;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.me.account.dto.AccountApplyResult;
import com.me.account.dto.FundsCommand;
import com.me.account.dto.TradeSettleResult;
import com.me.account.dto.TradeSettlementCommand;
import com.me.account.dto.TradeSettlementCommand.SettlementLeg;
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

    private final AccountServiceImpl accounts = new AccountServiceImpl();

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
