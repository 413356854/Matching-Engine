package com.exchange.order.matching.engine;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.exchange.common.market.Side;
import com.exchange.order.matching.TradeRecorder;
import org.junit.jupiter.api.Test;

class MatchingEngineTest {

    private final TradeRecorder trades = new TradeRecorder();
    private final MatchingEngine engine = new MatchingEngine(7, 1024, 1024, trades);

    @Test
    void restingSellIsMatchedAtMakerPrice() {
        assertThat(engine.submitLimit(1L, 100L, 10_000L, 50L, Side.SELL.code()))
                .isEqualTo(MatchingEngine.SUBMIT_ACCEPTED);
        assertThat(engine.submitLimit(2L, 200L, 10_100L, 50L, Side.BUY.code()))
                .isEqualTo(MatchingEngine.SUBMIT_ACCEPTED);

        assertThat(trades.size()).isEqualTo(1);
        long[] trade = trades.get(0);
        assertThat(trade[0]).isPositive();
        assertThat(trade[1]).isEqualTo(10_000L);   // maker price
        assertThat(trade[2]).isEqualTo(50L);       // quantity
        assertThat(trade[3]).isEqualTo(2L);        // taker
        assertThat(trade[4]).isEqualTo(1L);        // maker
        assertThat(trade[5]).isEqualTo((long) Side.BUY.code());
        assertThat(engine.bestBidPrice()).isEqualTo(-1L);
        assertThat(engine.bestAskPrice()).isEqualTo(-1L);
        assertThat(engine.activeOrderCount()).isZero();
    }

    @Test
    void matchesPriceThenTimePriority() {
        assertThat(engine.submitLimit(1L, 1L, 10_000L, 10L, Side.SELL.code()))
                .isEqualTo(MatchingEngine.SUBMIT_ACCEPTED);
        assertThat(engine.submitLimit(2L, 2L, 10_000L, 20L, Side.SELL.code()))
                .isEqualTo(MatchingEngine.SUBMIT_ACCEPTED);
        assertThat(engine.submitLimit(3L, 3L, 10_100L, 5L, Side.SELL.code()))
                .isEqualTo(MatchingEngine.SUBMIT_ACCEPTED);

        assertThat(engine.submitLimit(4L, 4L, 10_100L, 32L, Side.BUY.code()))
                .isEqualTo(MatchingEngine.SUBMIT_ACCEPTED);

        assertThat(trades.size()).isEqualTo(3);
        assertThat(trades.get(0)[1]).isEqualTo(10_000L);
        assertThat(trades.get(0)[2]).isEqualTo(10L);
        assertThat(trades.get(0)[4]).isEqualTo(1L);
        assertThat(trades.get(1)[1]).isEqualTo(10_000L);
        assertThat(trades.get(1)[2]).isEqualTo(20L);
        assertThat(trades.get(1)[4]).isEqualTo(2L);
        assertThat(trades.get(2)[1]).isEqualTo(10_100L);
        assertThat(trades.get(2)[2]).isEqualTo(2L);
        assertThat(trades.get(2)[4]).isEqualTo(3L);

        assertThat(engine.bestAskPrice()).isEqualTo(10_100L);
        assertThat(engine.bestAskQuantity()).isEqualTo(3L);
        assertThat(engine.bestBidPrice()).isEqualTo(-1L);
        assertThat(engine.activeOrderCount()).isEqualTo(1);
    }

    @Test
    void partialFillRestsRemainder() {
        engine.submitLimit(1L, 1L, 10_000L, 10L, Side.SELL.code());
        engine.submitLimit(2L, 2L, 10_000L, 50L, Side.BUY.code());

        assertThat(trades.size()).isEqualTo(1);
        assertThat(engine.bestBidPrice()).isEqualTo(10_000L);
        assertThat(engine.bestBidQuantity()).isEqualTo(40L);
        assertThat(engine.bestAskPrice()).isEqualTo(-1L);
        assertThat(engine.activeOrderCount()).isEqualTo(1);
    }

    @Test
    void rejectsInvalidDuplicateAndCapacity() {
        assertThat(engine.submitLimit(1L, 1L, 0L, 10L, Side.BUY.code()))
                .isEqualTo(MatchingEngine.SUBMIT_REJECTED_INVALID);
        assertThat(engine.submitLimit(1L, 1L, 100L, 10L, (byte) 9))
                .isEqualTo(MatchingEngine.SUBMIT_REJECTED_INVALID);

        assertThat(engine.submitLimit(2L, 1L, 9_000L, 10L, Side.BUY.code()))
                .isEqualTo(MatchingEngine.SUBMIT_ACCEPTED);
        assertThat(engine.submitLimit(2L, 1L, 9_000L, 10L, Side.BUY.code()))
                .isEqualTo(MatchingEngine.SUBMIT_REJECTED_DUPLICATE);

        MatchingEngine tiny = new MatchingEngine(7, 2, 8, trades);
        assertThat(tiny.submitLimit(1L, 1L, 100L, 1L, Side.BUY.code())).isEqualTo(MatchingEngine.SUBMIT_ACCEPTED);
        assertThat(tiny.submitLimit(2L, 1L, 99L, 1L, Side.BUY.code())).isEqualTo(MatchingEngine.SUBMIT_ACCEPTED);
        // 池满时仍优先识别重复单，且重复单不会覆盖/释放原挂单。
        assertThat(tiny.submitLimit(1L, 1L, 98L, 5L, Side.BUY.code()))
                .isEqualTo(MatchingEngine.SUBMIT_REJECTED_DUPLICATE);
        assertThat(tiny.bestBidPrice()).isEqualTo(100L);
        assertThat(tiny.activeOrderCount()).isEqualTo(2);
        assertThat(tiny.submitLimit(3L, 1L, 98L, 1L, Side.BUY.code()))
                .isEqualTo(MatchingEngine.SUBMIT_REJECTED_CAPACITY);
    }

    @Test
    void cancelRemovesRestingOrder() {
        engine.submitLimit(1L, 1L, 9_900L, 10L, Side.BUY.code());
        assertThat(engine.cancel(1L)).isEqualTo(MatchingEngine.CANCEL_ACCEPTED);
        assertThat(engine.cancel(1L)).isEqualTo(MatchingEngine.CANCEL_UNKNOWN_ORDER);
        assertThat(engine.bestBidPrice()).isEqualTo(-1L);
        assertThat(engine.activeOrderCount()).isZero();
    }

    @Test
    void modifyResubmitsAsTakerAndCanCross() {
        engine.submitLimit(10L, 1L, 10_000L, 10L, Side.SELL.code());
        engine.submitLimit(11L, 2L, 9_900L, 10L, Side.BUY.code());
        assertThat(engine.bestBidPrice()).isEqualTo(9_900L);

        assertThat(engine.modify(11L, 10_100L, 10L)).isEqualTo(MatchingEngine.MODIFY_ACCEPTED);
        assertThat(trades.size()).isEqualTo(1);
        assertThat(trades.get(0)[1]).isEqualTo(10_000L);
        assertThat(trades.get(0)[2]).isEqualTo(10L);
        assertThat(engine.bestAskPrice()).isEqualTo(-1L);
        assertThat(engine.activeOrderCount()).isZero();
    }

    @Test
    void modifyRejectsUnknownAndInvalid() {
        engine.submitLimit(20L, 1L, 9_900L, 10L, Side.BUY.code());
        assertThat(engine.modify(999L, 9_800L, 5L)).isEqualTo(MatchingEngine.MODIFY_UNKNOWN_ORDER);
        assertThat(engine.modify(20L, 0L, 5L)).isEqualTo(MatchingEngine.MODIFY_INVALID);
        assertThat(engine.modify(20L, 9_800L, 0L)).isEqualTo(MatchingEngine.MODIFY_INVALID);
    }

    @Test
    void tradeIdsAreUniqueAndCarrySymbolPrefix() {
        engine.submitLimit(1L, 1L, 100L, 5L, Side.SELL.code());
        engine.submitLimit(2L, 1L, 100L, 5L, Side.BUY.code());
        engine.submitLimit(3L, 1L, 101L, 5L, Side.SELL.code());
        engine.submitLimit(4L, 1L, 101L, 5L, Side.BUY.code());
        assertThat(trades.size()).isEqualTo(2);
        assertThat(trades.get(0)[0]).isNotEqualTo(trades.get(1)[0]);
        assertThat((trades.get(0)[0] >>> 48) & 0xFFFF).isEqualTo(7L);
    }

    @Test
    void depthAccessorsAreBounded() {
        assertThat(engine.bestBidPrice()).isEqualTo(-1L);
        engine.submitLimit(1L, 1L, 100L, 10L, Side.BUY.code());
        assertThatThrownBy(() -> engine.bidPriceAt(-1)).isInstanceOf(IndexOutOfBoundsException.class);
        assertThatThrownBy(() -> engine.bidPriceAt(1)).isInstanceOf(IndexOutOfBoundsException.class);
    }

    @Test
    void marketBuyIsQuantityBasedAndStopsAtBudget() {
        // 卖单：1 @ 10_000，2 @ 10_100；预算恰好买 1 个 @ 10_000。
        engine.submitLimit(1L, 1L, 10_000L, 10L, Side.SELL.code());
        engine.submitLimit(2L, 2L, 10_100L, 10L, Side.SELL.code());

        assertThat(engine.submitMarket(3L, 3L, 20L, Side.BUY.code(), 100_000L))
                .isEqualTo(MatchingEngine.SUBMIT_ACCEPTED);

        assertThat(trades.size()).isEqualTo(1);
        assertThat(trades.get(0)[1]).isEqualTo(10_000L);
        assertThat(trades.get(0)[2]).isEqualTo(10L);
        assertThat(engine.isResting(3L)).isFalse();
        assertThat(engine.bestAskPrice()).isEqualTo(10_100L);
        assertThat(engine.bestAskQuantity()).isEqualTo(10L);
        assertThat(engine.activeOrderCount()).isEqualTo(1);
    }

    @Test
    void marketBuyWithoutEnoughBudgetStopsWithoutTrade() {
        engine.submitLimit(1L, 1L, 100L, 10L, Side.SELL.code());
        // 预算 1 买不起 1 个单位（价格 100）：预算耗尽即停止，不产生成交、不挂单。
        assertThat(engine.submitMarket(2L, 2L, 10L, Side.BUY.code(), 1L))
                .isEqualTo(MatchingEngine.SUBMIT_ACCEPTED);
        assertThat(trades.size()).isZero();
        assertThat(engine.isResting(2L)).isFalse();
        assertThat(engine.activeOrderCount()).isEqualTo(1);
    }

    @Test
    void marketSellMatchesBidsAndIocsRemainder() {
        engine.submitLimit(1L, 1L, 100L, 10L, Side.BUY.code());

        assertThat(engine.submitMarket(2L, 2L, 25L, Side.SELL.code(), 0L))
                .isEqualTo(MatchingEngine.SUBMIT_ACCEPTED);

        assertThat(trades.size()).isEqualTo(1);
        assertThat(trades.get(0)[2]).isEqualTo(10L);
        assertThat(engine.isResting(2L)).isFalse();
        assertThat(engine.activeOrderCount()).isZero();

        // 市价单永不挂单，撤单返回未找到。
        assertThat(engine.cancel(2L)).isEqualTo(MatchingEngine.CANCEL_UNKNOWN_ORDER);
    }

    @Test
    void marketOrderOnEmptyBookIsFullyIoc() {
        assertThat(engine.submitMarket(1L, 1L, 10L, Side.BUY.code(), 100_000L))
                .isEqualTo(MatchingEngine.SUBMIT_ACCEPTED);
        assertThat(engine.submitMarket(2L, 2L, 10L, Side.SELL.code(), 0L))
                .isEqualTo(MatchingEngine.SUBMIT_ACCEPTED);
        assertThat(trades.size()).isZero();
        assertThat(engine.activeOrderCount()).isZero();
    }

    @Test
    void rejectsMarketOrderWithNonZeroPriceAndInvalidType() {
        assertThat(engine.submit(1L, 1L, Side.BUY.code(), (byte) 1, 1L, 10L, 100L))
                .isEqualTo(MatchingEngine.SUBMIT_REJECTED_INVALID);
        assertThat(engine.submit(2L, 1L, Side.BUY.code(), (byte) 9, 1L, 10L, 100L))
                .isEqualTo(MatchingEngine.SUBMIT_REJECTED_INVALID);
        assertThat(engine.submitLimit(3L, 1L, 0L, 10L, Side.BUY.code()))
                .isEqualTo(MatchingEngine.SUBMIT_REJECTED_INVALID);
    }

    @Test
    void dustMakerClosedAfterPartialFillAndTakerDustDoesNotRest() {
        // scales: 2 / 8 / 6，金额 netScale = 6 - 2 - 8 = -4。
        TradeRecorder dustTrades = new TradeRecorder();
        MatchingEngine scaled = new MatchingEngine(1, 64, 64, dustTrades, 2, 8, 6);

        // maker 剩余 10_001，金额 = floor(10001 / 10000) = 1，可以挂单。
        assertThat(scaled.submitLimit(1L, 10L, 1L, 10_001L, Side.SELL.code()))
                .isEqualTo(MatchingEngine.SUBMIT_ACCEPTED);
        // taker 10_000：成交后 maker 剩 1，金额 floor = 0 -> 微尘关闭并回调。
        assertThat(scaled.submitLimit(2L, 20L, 1L, 10_000L, Side.BUY.code()))
                .isEqualTo(MatchingEngine.SUBMIT_ACCEPTED);

        assertThat(dustTrades.size()).isEqualTo(1);
        assertThat(dustTrades.get(0)[2]).isEqualTo(10_000L);
        assertThat(dustTrades.closedOrderIds).containsExactly(1L);
        assertThat(scaled.isResting(1L)).isFalse();
        assertThat(scaled.activeOrderCount()).isZero();

        // taker 剩余数量自身是微尘（金额 floor = 0）：不产生成交、不挂单。
        TradeRecorder takerDustTrades = new TradeRecorder();
        MatchingEngine scaled2 = new MatchingEngine(1, 64, 64, takerDustTrades, 2, 8, 6);
        scaled2.submitLimit(10L, 10L, 1L, 10_000L, Side.SELL.code());
        scaled2.submitLimit(11L, 20L, 1L, 1L, Side.BUY.code());

        assertThat(takerDustTrades.size()).isZero();
        assertThat(scaled2.isResting(11L)).isFalse();
        assertThat(scaled2.isResting(10L)).isTrue();
        assertThat(scaled2.activeOrderCount()).isEqualTo(1);
    }
}