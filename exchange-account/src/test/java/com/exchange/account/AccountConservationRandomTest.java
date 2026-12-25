package com.exchange.account;

import static org.assertj.core.api.Assertions.assertThat;

import com.exchange.account.partition.AccountEngine;
import com.exchange.common.market.Side;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import org.junit.jupiter.api.Test;

/** Random explicit freeze/settle/release stream: per-account totals must be conserved. */
class AccountConservationRandomTest {

    private static final int CURRENCY_ACCOUNTS = 4;
    private static final int USERS = 6;
    private static final int SEEDS = 3;
    private static final int ORDERS_PER_SIDE = 200;
    private static final int MAX_TRADES = 3_000;

    @Test
    void randomTradesPreservePerAccountTotals() {
        for (long seed = 0; seed < SEEDS; seed++) {
            runSeed(seed);
        }
    }

    private void runSeed(long seed) {
        Random random = new Random(seed);
        AccountEngine engine = new AccountEngine(CURRENCY_ACCOUNTS, 4);

        long[] initialTotals = new long[CURRENCY_ACCOUNTS];
        for (long userId = 1; userId <= USERS; userId++) {
            engine.deposit(userId, 0, 20_000L);
            engine.deposit(userId, 1, 10_000_000L);
            engine.deposit(userId, 2, 20_000L);
            engine.deposit(userId, 3, 10_000_000L);
        }
        for (int account = 0; account < CURRENCY_ACCOUNTS; account++) {
            initialTotals[account] = engine.total(account);
        }

        List<SimOrder> buys1 = new ArrayList<>();
        List<SimOrder> sells1 = new ArrayList<>();
        List<SimOrder> buys2 = new ArrayList<>();
        List<SimOrder> sells2 = new ArrayList<>();
        long orderId = 0L;

        for (int symbol = 1; symbol <= 2; symbol++) {
            int baseAccount = symbol == 1 ? 0 : 2;
            int quoteAccount = symbol == 1 ? 1 : 3;
            for (int i = 0; i < ORDERS_PER_SIDE; i++) {
                for (boolean buy : new boolean[] {true, false}) {
                    orderId++;
                    long userId = 1L + random.nextInt(USERS);
                    long price = 1_000L + random.nextInt(21) - 10L;
                    long quantity = 1L + random.nextInt(20);
                    byte side = buy ? Side.BUY.code() : Side.SELL.code();
                    int frozenAccount = buy ? quoteAccount : baseAccount;
                    long frozenAmount = buy ? price * quantity : quantity;
                    assertThat(engine.freeze(userId, orderId, frozenAccount, frozenAmount))
                            .isEqualTo(AccountResult.OK);
                    SimOrder order = new SimOrder(
                            orderId, userId, symbol, baseAccount, quoteAccount, side,
                            price, quantity, frozenAccount, frozenAmount);
                    if (symbol == 1) {
                        (buy ? buys1 : sells1).add(order);
                    } else {
                        (buy ? buys2 : sells2).add(order);
                    }
                }
            }
        }

        long tradeId = 0L;
        int trades = 0;
        int attempts = 0;
        while (trades < MAX_TRADES && attempts < MAX_TRADES * 4) {
            attempts++;
            boolean symbolOne = random.nextBoolean();
            List<SimOrder> buys = symbolOne ? buys1 : buys2;
            List<SimOrder> sells = symbolOne ? sells1 : sells2;
            if (buys.isEmpty() || sells.isEmpty()) {
                break;
            }
            SimOrder buy = buys.get(random.nextInt(buys.size()));
            SimOrder sell = sells.get(random.nextInt(sells.size()));
            if (buy.remainingQuantity <= 0 || sell.remainingQuantity <= 0
                    || buy.price < sell.price) {
                continue;
            }
            long quantity = 1L + random.nextInt(
                    (int) Math.min(buy.remainingQuantity, sell.remainingQuantity));
            long tradePrice = sell.price; // maker (sell) price; must be within buy limit
            long notional = tradePrice * quantity;
            tradeId++;

            assertThat(engine.settle(
                    buy.userId, tradeId, buy.orderId,
                    buy.quoteAccount, notional, buy.baseAccount, quantity))
                    .as("seed=%s trade=%s buyer", seed, tradeId)
                    .isEqualTo(AccountResult.OK);
            assertThat(engine.settle(
                    sell.userId, tradeId, sell.orderId,
                    sell.baseAccount, quantity, sell.quoteAccount, notional))
                    .as("seed=%s trade=%s seller", seed, tradeId)
                    .isEqualTo(AccountResult.OK);

            buy.remainingQuantity -= quantity;
            buy.frozenRemaining -= notional;
            sell.remainingQuantity -= quantity;
            sell.frozenRemaining -= quantity;
            if (buy.remainingQuantity == 0) {
                releaseRemainder(engine, buy, seed);
                buys.remove(buy);
            }
            if (sell.remainingQuantity == 0) {
                releaseRemainder(engine, sell, seed);
                sells.remove(sell);
            }
            trades++;
        }
        assertThat(trades).as("seed=%s executed trades", seed).isGreaterThan(10);

        for (List<SimOrder> list : List.of(buys1, sells1, buys2, sells2)) {
            for (SimOrder order : list) {
                releaseRemainder(engine, order, seed);
            }
            list.clear();
        }

        for (int account = 0; account < CURRENCY_ACCOUNTS; account++) {
            assertThat(engine.total(account)).as("seed=%s account=%s conserved", seed, account)
                    .isEqualTo(initialTotals[account]);
            assertThat(engine.totalFrozen(account)).as("seed=%s account=%s frozen released", seed, account)
                    .isZero();
        }
        engine.assertInvariants();
    }

    private static void releaseRemainder(AccountEngine engine, SimOrder order, long seed) {
        if (order.frozenRemaining <= 0L) {
            return;
        }
        long amount = order.frozenRemaining;
        order.frozenRemaining = 0L;
        assertThat(engine.release(order.userId, order.orderId, order.frozenAccount, amount))
                .as("seed=%s release order=%s", seed, order.orderId)
                .isEqualTo(AccountResult.OK);
    }

    private static final class SimOrder {
        final long orderId;
        final long userId;
        final int symbolId;
        final int baseAccount;
        final int quoteAccount;
        final byte side;
        final long price;
        final long quantity;
        final int frozenAccount;
        long remainingQuantity;
        long frozenRemaining;

        SimOrder(
                long orderId,
                long userId,
                int symbolId,
                int baseAccount,
                int quoteAccount,
                byte side,
                long price,
                long quantity,
                int frozenAccount,
                long frozenAmount) {
            this.orderId = orderId;
            this.userId = userId;
            this.symbolId = symbolId;
            this.baseAccount = baseAccount;
            this.quoteAccount = quoteAccount;
            this.side = side;
            this.price = price;
            this.quantity = quantity;
            this.frozenAccount = frozenAccount;
            this.remainingQuantity = quantity;
            this.frozenRemaining = frozenAmount;
        }
    }
}
