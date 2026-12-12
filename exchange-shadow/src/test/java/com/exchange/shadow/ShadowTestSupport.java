package com.exchange.shadow;

import com.exchange.order.matching.engine.TradeSink;
import com.exchange.order.wal.OrderStateMachine;
import com.exchange.wal.WalRecord;
import com.exchange.wal.WalWriter;

public final class ShadowTestSupport {

    public static final TradeSink NULL_SINK = (a, b, c, d, e, f, g) -> { };

    private ShadowTestSupport() {
    }

    public static long append(
            WalWriter writer, OrderStateMachine state, long sequence, int eventType, byte[] payload) {
        writer.append(sequence, eventType, payload);
        state.apply(new WalRecord(sequence, eventType, payload));
        return sequence + 1L;
    }
}