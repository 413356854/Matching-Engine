package com.exchange.account;

import static org.assertj.core.api.Assertions.assertThat;

import com.exchange.account.partition.AccountEngine;
import com.exchange.account.settlement.SymbolAssets;
import com.exchange.common.market.Side;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import org.junit.jupiter.api.Test;

/** Random freeze/settle/release stream: per-asset totals must be conserved. */
class AccountConservationRandomTest {

    private static final int ASSETS = 4;
    private static final int ACCOUNTS = 6;
    private static final int SEEDS = 3;
    private static final int ORDERS_PER_SIDE = 200;
    private static final int MAX_TRADES = 3_000;

    @Test
    void randomTradesPreservePerAssetTotals() {
        for (long seed = 0; seed < SEEDS; seed++) {
            runSeed(seed);
        }
    }

    private void runSeed(long seed) {
        Random random = new Random(seed);
        SymbolAssets symbolAssets = new SymbolAssets(3, ASSETS);
        symbolAssets.register(1, 0, 1);
        symbolAssets.register(2, 2, 3);
        AccountEngine engine = new AccountEngine(ACCOUNTS, ASSETS, 4, symbolAssets, 2_000, 20_000);

        long[] initialTotals = new long[ASSETS];
        for (long accountId = 1; accountId <= ACCOUNTS; accountId++) {
            engine.deposit(accountId, 0, 20_000L);
            engine.deposit(accountId, 1, 10_000_000L);
            engine.deposit(accountId, 2, 20_000L);
            engine.deposit(accountId, 3, 10_000_000L);
        }
        for (int asset = 0; asset < ASSETS; asset++) {
            initialTotals[asset] = engine.total(asset);
        }

        List<SimOrder> buys1 = new ArrayList<>();
        List<SimOrder> sells1 = new ArrayList<>();
        List<SimOrder> buys2 = new ArrayList<>();
        List<SimOrder> sells2 = new ArrayList<>();
        long orderId = 0L;
        long freezeId = 0L;

        for (int symbol = 1; symbol <= 2; symbol++) {
            for (int i = 0; i < ORDERS_PER_SIDE; i++) {
                for (boolean buy : new boolean[] {true, false}) {
                    orderId++;
                    freezeId++;
                    long accountId = 1L + random.nextInt(ACCOUNTS);
                    long price = 1_000L + random.nextInt(21) - 10L;
                    long quantity = 1L + random.nextInt(20);
                    byte side = buy ? Side.BUY.code() : Side.SELL.code();
                    assertThat(engine.freezeForOrder(accountId, orderId, freezeId, symbol, side, price, quantity))
                            .isEqualTo(AccountResult.OK);
                    SimOrder order = new SimOrder(orderId, accountId, symbol, side, price, quantity);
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
            if (buy.remaining <= 0 || sell.remaining <= 0 || buy.price < sell.price) {
                continue;
            }
            long quantity = 1L + random.nextInt((int) Math.min(buy.remaining, sell.remaining));
            long tradePrice = sell.price; // maker (sell) price; must be within buy limit
            tradeId++;
            byte result = engine.settleTrade(
                    tradeId, buy.symbolId, buy.orderId, sell.orderId, buy.accountId, sell.accountId,
                    tradePrice, quantity, Side.BUY.code());
            assertThat(result)
                    .as("seed=%s trade=%s settle", seed, tradeId)
                    .isEqualTo(AccountResult.OK);
            buy.remaining -= quantity;
            sell.remaining -= quantity;
            if (buy.remaining == 0) {
                release(engine, buy, seed);
                buys.remove(buy);
            }
            if (sell.remaining == 0) {
                release(engine, sell, seed);
                sells.remove(sell);
            }
            trades++;
        }
        assertThat(trades).as("seed=%s executed trades", seed).isGreaterThan(10);

        for (List<SimOrder> list : List.of(buys1, sells1, buys2, sells2)) {
            for (SimOrder order : list) {
                release(engine, order, seed);
            }
            list.clear();
        }

        for (int asset = 0; asset < ASSETS; asset++) {
            assertThat(engine.total(asset)).as("seed=%s asset=%s conserved", seed, asset)
                    .isEqualTo(initialTotals[asset]);
            assertThat(engine.totalFrozen(asset)).as("seed=%s asset=%s frozen released", seed, asset).isZero();
        }
        engine.assertInvariants();
    }

    private static void release(AccountEngine engine, SimOrder order, long seed) {
        byte result = engine.releaseOrder(order.accountId, order.orderId);
        assertThat(result)
                .as("seed=%s release order=%s", seed, order.orderId)
                .isIn(AccountResult.OK, AccountResult.UNKNOWN_ORDER);
    }

    private static final class SimOrder {
        final long orderId;
        final long accountId;
        final int symbolId;
        final byte side;
        final long price;
        long remaining;

        SimOrder(long orderId, long accountId, int symbolId, byte side, long price, long quantity) {
            this.orderId = orderId;
            this.accountId = accountId;
            this.symbolId = symbolId;
            this.side = side;
            this.price = price;
            this.remaining = quantity;
        }
    }
}