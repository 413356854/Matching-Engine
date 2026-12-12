package com.exchange.order.matching;

import static org.assertj.core.api.Assertions.assertThat;

import com.exchange.common.market.Side;
import com.exchange.order.matching.engine.MatchingEngine;
import com.exchange.order.matching.reference.ReferenceMatchingEngine;
import com.exchange.order.matching.reference.ReferenceMatchingEngine.RefTrade;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Random;
import java.util.Set;
import org.junit.jupiter.api.Test;

/** Randomized differential test: matching engine vs a straightforward reference implementation. */
class RandomizedDifferentialTest {

    private static final int SEEDS = 10;
    private static final int OPERATIONS_PER_SEED = 10_000;
    private static final int CAPACITY = 20_000;

    @Test
    void randomStreamsMatchReferenceImplementation() {
        for (long seed = 0; seed < SEEDS; seed++) {
            runSeed(seed);
        }
    }

    private void runSeed(long seed) {
        Random random = new Random(seed);
        TradeRecorder recorder = new TradeRecorder();
        MatchingEngine engine = new MatchingEngine(11, CAPACITY, CAPACITY, recorder);
        ReferenceMatchingEngine reference = new ReferenceMatchingEngine(11);

        long[] active = new long[OPERATIONS_PER_SEED + 16];
        int activeCount = 0;
        long nextOrderId = 1L;
        long mid = 10_000L;

        for (int op = 0; op < OPERATIONS_PER_SEED; op++) {
            int kind = random.nextInt(100);
            if (activeCount == 0 || kind < 60) {
                long orderId = nextOrderId++;
                long price = mid + random.nextInt(41) - 20;
                long quantity = random.nextInt(50) + 1;
                byte side = random.nextBoolean() ? Side.BUY.code() : Side.SELL.code();

                byte engineResult = engine.submitLimit(orderId, 1L + (orderId % 17), price, quantity, side);
                boolean refResult = reference.submit(orderId, 1L + (orderId % 17), price, quantity, side);
                assertThat(engineResult == MatchingEngine.SUBMIT_ACCEPTED)
                        .as("seed=%s op=%s submit accepted", seed, op)
                        .isEqualTo(refResult);
                if (refResult) {
                    active[activeCount++] = orderId;
                }
            } else if (kind < 80) {
                int index = random.nextInt(activeCount);
                long orderId = active[index];
                byte engineResult = engine.cancel(orderId);
                boolean refResult = reference.cancel(orderId);
                assertThat(engineResult == MatchingEngine.CANCEL_ACCEPTED)
                        .as("seed=%s op=%s cancel", seed, op)
                        .isEqualTo(refResult);
                if (refResult) {
                    activeCount = removeAt(active, activeCount, index);
                }
            } else {
                int index = random.nextInt(activeCount);
                long orderId = active[index];
                long newPrice = mid + random.nextInt(41) - 20;
                long newQuantity = random.nextInt(80) + 1;
                byte engineResult = engine.modify(orderId, newPrice, newQuantity);
                boolean refResult = reference.modify(orderId, newPrice, newQuantity);
                boolean accepted = engineResult == MatchingEngine.MODIFY_ACCEPTED;
                assertThat(accepted)
                        .as("seed=%s op=%s modify accepted", seed, op)
                        .isEqualTo(refResult);
                if (accepted && !reference.hasOrder(orderId)) {
                    activeCount = removeAt(active, activeCount, index);
                }
            }

            assertThat(engine.bestBidPrice()).as("seed=%s op=%s best bid", seed, op)
                    .isEqualTo(reference.bestBidPrice());
            assertThat(engine.bestAskPrice()).as("seed=%s op=%s best ask", seed, op)
                    .isEqualTo(reference.bestAskPrice());
            assertThat(engine.bestBidQuantity()).as("seed=%s op=%s bid qty", seed, op)
                    .isEqualTo(reference.bestBidQuantity());
            assertThat(engine.bestAskQuantity()).as("seed=%s op=%s ask qty", seed, op)
                    .isEqualTo(reference.bestAskQuantity());
            if (op % 64 == 0) {
                assertDepth(seed, op, engine, reference);
            }
        }
        assertDepth(seed, OPERATIONS_PER_SEED, engine, reference);
        assertThat(engine.activeOrderCount()).as("seed=%s active orders", seed)
                .isEqualTo(reference.activeOrderCount());
        assertTrades(seed, recorder, reference);
    }

    private static int removeAt(long[] array, int count, int index) {
        array[index] = array[count - 1];
        return count - 1;
    }

    private static void assertDepth(long seed, int op, MatchingEngine engine, ReferenceMatchingEngine reference) {
        List<long[]> expectedBids = reference.depth(true, 11);
        if (expectedBids.size() < 11) {
            assertThat(engine.bidLevelCount()).as("seed=%s op=%s bid levels", seed, op)
                    .isEqualTo(expectedBids.size());
        } else {
            assertThat(engine.bidLevelCount()).as("seed=%s op=%s bid levels", seed, op)
                    .isGreaterThanOrEqualTo(11);
        }
        int bidCompare = Math.min(expectedBids.size(), 10);
        for (int i = 0; i < bidCompare; i++) {
            long[] expected = expectedBids.get(i);
            assertThat(engine.bidPriceAt(i)).as("seed=%s op=%s bid price %s", seed, op, i).isEqualTo(expected[0]);
            assertThat(engine.bidQuantityAt(i)).as("seed=%s op=%s bid qty %s", seed, op, i).isEqualTo(expected[1]);
            assertThat(engine.bidOrderCountAt(i)).as("seed=%s op=%s bid orders %s", seed, op, i).isEqualTo(expected[2]);
        }
        List<long[]> expectedAsks = reference.depth(false, 11);
        if (expectedAsks.size() < 11) {
            assertThat(engine.askLevelCount()).as("seed=%s op=%s ask levels", seed, op)
                    .isEqualTo(expectedAsks.size());
        } else {
            assertThat(engine.askLevelCount()).as("seed=%s op=%s ask levels", seed, op)
                    .isGreaterThanOrEqualTo(11);
        }
        int askCompare = Math.min(expectedAsks.size(), 10);
        for (int i = 0; i < askCompare; i++) {
            long[] expected = expectedAsks.get(i);
            assertThat(engine.askPriceAt(i)).as("seed=%s op=%s ask price %s", seed, op, i).isEqualTo(expected[0]);
            assertThat(engine.askQuantityAt(i)).as("seed=%s op=%s ask qty %s", seed, op, i).isEqualTo(expected[1]);
            assertThat(engine.askOrderCountAt(i)).as("seed=%s op=%s ask orders %s", seed, op, i).isEqualTo(expected[2]);
        }
    }

    private static void assertTrades(long seed, TradeRecorder recorder, ReferenceMatchingEngine reference) {
        List<RefTrade> expected = reference.trades();
        assertThat(recorder.size()).as("seed=%s trade count", seed).isEqualTo(expected.size());
        Set<Long> tradeIds = new HashSet<>();
        for (int i = 0; i < expected.size(); i++) {
            long[] actual = recorder.get(i);
            RefTrade trade = expected.get(i);
            assertThat(actual[1]).as("seed=%s trade %s price", seed, i).isEqualTo(trade.price());
            assertThat(actual[2]).as("seed=%s trade %s qty", seed, i).isEqualTo(trade.quantity());
            assertThat(actual[3]).as("seed=%s trade %s taker", seed, i).isEqualTo(trade.takerOrderId());
            assertThat(actual[4]).as("seed=%s trade %s maker", seed, i).isEqualTo(trade.makerOrderId());
            assertThat(actual[5]).as("seed=%s trade %s side", seed, i).isEqualTo((long) trade.takerSide());
            assertThat(tradeIds.add(actual[0])).as("seed=%s trade %s unique id", seed, i).isTrue();
        }
    }
}