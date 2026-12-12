package com.exchange.order.matching;

import com.exchange.order.matching.engine.TradeSink;
import java.util.ArrayList;
import java.util.List;

/** Test helper: records trades without touching the hot path in production code. */
public final class TradeRecorder implements TradeSink {

    public final List<long[]> trades = new ArrayList<>();

    @Override
    public void onTrade(
            long tradeId,
            int symbolId,
            long price,
            long quantity,
            long takerOrderId,
            long makerOrderId,
            byte takerSide) {
        trades.add(new long[] {tradeId, price, quantity, takerOrderId, makerOrderId, takerSide});
    }

    public int size() {
        return trades.size();
    }

    public long[] get(int index) {
        return trades.get(index);
    }
}