package com.exchange.order.matching.event;

import static org.assertj.core.api.Assertions.assertThat;

import com.exchange.common.market.EventType;
import com.exchange.common.market.Side;
import com.exchange.order.event.MatchingEventLoop;
import com.exchange.order.matching.TradeRecorder;
import com.exchange.order.matching.engine.MatchingEngine;
import org.junit.jupiter.api.Test;

class MatchingEventLoopTest {

    @Test
    void dispatchesPublishedEventsToEngine() {
        TradeRecorder trades = new TradeRecorder();
        MatchingEngine engine = new MatchingEngine(1, 1024, 1024, trades);
        try (MatchingEventLoop loop = new MatchingEventLoop(engine, 64)) {
            loop.start();
            for (int i = 1; i <= 50; i++) {
                assertThat(loop.tryPublish(EventType.NEW_ORDER, i, 1L, 10_000L, 10L, 1, Side.SELL.code()))
                        .isTrue();
            }
            assertThat(loop.awaitProcessed(50L, 5_000L)).isTrue();
            assertThat(engine.bestAskPrice()).isEqualTo(10_000L);
            assertThat(engine.activeOrderCount()).isEqualTo(50);

            assertThat(loop.tryPublish(EventType.CANCEL_ORDER, 1L, 1L, 0L, 0L, 1, (byte) 0)).isTrue();
            assertThat(loop.awaitProcessed(51L, 5_000L)).isTrue();
            assertThat(engine.activeOrderCount()).isEqualTo(49);
        }
    }

    @Test
    void tryPublishReturnsFalseWhenRingBufferIsFull() {
        TradeRecorder trades = new TradeRecorder();
        MatchingEngine engine = new MatchingEngine(1, 1024, 1024, trades);
        MatchingEventLoop loop = new MatchingEventLoop(engine, 8);
        try {
            for (int i = 0; i < 8; i++) {
                assertThat(loop.tryPublish(EventType.NEW_ORDER, i + 1, 1L, 100L + i, 1L, 1, Side.BUY.code()))
                        .isTrue();
            }
            assertThat(loop.tryPublish(EventType.NEW_ORDER, 99L, 1L, 100L, 1L, 1, Side.BUY.code()))
                    .isFalse();
        } finally {
            loop.close();
        }
    }
}