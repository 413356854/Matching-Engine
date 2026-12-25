package com.exchange.history;

import static org.assertj.core.api.Assertions.assertThat;

import com.exchange.common.history.FundsOp;
import com.exchange.common.history.HistoryEvent;
import com.exchange.common.market.Side;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;

class KafkaHistorySinkTest {

    private static final class RecordingTransport implements HistoryTransport {
        private final List<String> topics = new ArrayList<>();
        private final List<String> keys = new ArrayList<>();
        private final List<HistoryEvent> events = new ArrayList<>();
        private final AtomicInteger flushes = new AtomicInteger();
        private boolean closed;

        @Override
        public void send(String topic, String key, byte[] payload, SendCallback callback) {
            topics.add(topic);
            keys.add(key);
            events.add(HistoryEventCodec.decode(payload));
            callback.onComplete(null);
        }

        @Override
        public void flush() {
            flushes.incrementAndGet();
        }

        @Override
        public void close() {
            closed = true;
        }
    }

    @Test
    void publishesHistoryEventsToKafkaAndFlushesOnClose() {
        KafkaHistoryConfig config = new KafkaHistoryConfig(
                true, "localhost:9092", "history-test", "mftp.history.events", 1_024);
        RecordingTransport transport = new RecordingTransport();
        KafkaHistorySink sink = new KafkaHistorySink(config, transport);
        try {
            sink.onTrade(11L, 1, 100L, 2L, 200L, 7L, 8L, Side.BUY.code(), 1_000L);
            sink.onReject(12L, 101L, 1, Side.SELL.code(), (byte) 3, 100L, 4L, 2_000L);
            sink.onFundsFlow(
                    101L, 1, FundsOp.FREEZE, 12L, 0L, 400L, 600L, 400L, 3_000L);
            sink.onOrder(
                    12L, 101L, 1, Side.SELL.code(), (byte) 0,
                    100L, 4L, 0L, 4L, 2_000L, 3_500L);

            sink.flush();

            assertThat(transport.topics).containsOnly("mftp.history.events");
            assertThat(transport.topics).hasSize(4);
            assertThat(transport.keys).containsExactly("1:11", "3:12", "4:101", "2:12");
            assertThat(transport.events)
                    .extracting(event -> event.kind)
                    .containsExactly(
                            HistoryEvent.TRADE,
                            HistoryEvent.REJECT,
                            HistoryEvent.FUNDS,
                            HistoryEvent.ORDER);
            assertThat(transport.events.get(0).tradeId).isEqualTo(11L);
            assertThat(transport.events.get(1).reason).isEqualTo((byte) 3);
            assertThat(transport.events.get(2).eventId).isEqualTo(1L);
            assertThat(transport.events.get(3).updatedAtMicros).isEqualTo(3_500L);
            assertThat(sink.stats().enqueued()).isEqualTo(4L);
            assertThat(sink.stats().dropped()).isZero();
            assertThat(sink.stats().sent()).isEqualTo(4L);
            assertThat(sink.stats().failed()).isZero();
        } finally {
            sink.close();
        }
        assertThat(transport.flushes.get()).isGreaterThanOrEqualTo(2);
        assertThat(transport.closed).isTrue();
    }

    @Test
    void receivesOneBatchAndPublishesAllEventsInOrder() {
        KafkaHistoryConfig config = new KafkaHistoryConfig(
                true, "localhost:9092", "history-test", "mftp.history.events", 1_024);
        RecordingTransport transport = new RecordingTransport();
        KafkaHistorySink sink = new KafkaHistorySink(config, transport);
        try {
            HistoryEvent trade = new HistoryEvent();
            trade.kind = HistoryEvent.TRADE;
            trade.tsMicros = 1_000L;
            trade.tradeId = 21L;
            trade.symbolId = 1;
            trade.price = 100L;
            trade.quantity = 2L;
            trade.amount = 200L;
            trade.takerOrderId = 7L;
            trade.makerOrderId = 8L;
            trade.takerSide = Side.BUY.code();
            HistoryEvent reject = new HistoryEvent();
            reject.kind = HistoryEvent.REJECT;
            reject.tsMicros = 2_000L;
            reject.orderId = 22L;
            reject.userId = 101L;
            reject.symbolId = 1;
            reject.side = Side.SELL.code();
            reject.reason = 3;
            reject.price = 100L;
            reject.quantity = 4L;
            HistoryEvent funds = new HistoryEvent();
            funds.kind = HistoryEvent.FUNDS;
            funds.tsMicros = 3_000L;
            funds.userId = 101L;
            funds.accountId = 1;
            funds.op = FundsOp.FREEZE;
            funds.orderId = 22L;
            funds.amount = 400L;
            funds.availableAfter = 600L;
            funds.frozenAfter = 400L;

            sink.onBatch(List.of(trade, reject, funds));
            sink.flush();

            assertThat(transport.events).extracting(event -> event.kind)
                    .containsExactly(
                            HistoryEvent.TRADE, HistoryEvent.REJECT, HistoryEvent.FUNDS);
            assertThat(transport.events.get(0).tradeId).isEqualTo(21L);
            assertThat(transport.events.get(1).reason).isEqualTo((byte) 3);
            assertThat(transport.events.get(2).eventId).isEqualTo(1L);
            assertThat(transport.events.get(2).availableAfter).isEqualTo(600L);
            assertThat(sink.stats().enqueued()).isEqualTo(3L);
            assertThat(sink.stats().sent()).isEqualTo(3L);
            assertThat(sink.stats().dropped()).isZero();
        } finally {
            sink.close();
        }
    }
}
