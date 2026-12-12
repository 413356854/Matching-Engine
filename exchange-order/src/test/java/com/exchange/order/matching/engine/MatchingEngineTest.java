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
}