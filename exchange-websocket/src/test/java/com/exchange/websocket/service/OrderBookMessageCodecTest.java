package com.exchange.websocket.service;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.exchange.common.kline.KlineInterval;
import com.exchange.common.kline.KlineSnapshot;
import com.exchange.common.market.OrderBookSnapshot;
import com.exchange.common.market.Side;
import com.exchange.marketdata.trade.TradeRecord;
import com.exchange.marketdata.vo.KlineView;
import com.exchange.marketdata.vo.TradeView;
import com.exchange.websocket.dto.OrderBookSubscriptionCommand;
import com.exchange.websocket.vo.OrderBookMessage;
import java.util.List;
import org.junit.jupiter.api.Test;

class OrderBookMessageCodecTest {

    private final OrderBookMessageCodec codec = new OrderBookMessageCodec();

    @Test
    void readsSubscribeCommandAndIgnoresUnknownFields() {
        OrderBookSubscriptionCommand command = codec.readCommand(
                "{\"action\":\"subscribe\",\"symbol\":\"BTC-USDT\",\"depth\":10,\"extra\":true}");

        assertThat(command.action()).isEqualTo("subscribe");
        assertThat(command.symbol()).isEqualTo("BTC-USDT");
        assertThat(command.depth()).isEqualTo(10);
    }

    @Test
    void rejectsEmptyOrMalformedCommand() {
        assertThatThrownBy(() -> codec.readCommand("   "))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> codec.readCommand("{not-json"))
                .isInstanceOf(RuntimeException.class);
    }

    @Test
    void writesOrderBookSnapshotWithTruncatedDepthAndOmittedNulls() {
        OrderBookSnapshot snapshot = new OrderBookSnapshot(
                1, 7L, 1_700_000_000_000_000L,
                List.of(
                        new OrderBookSnapshot.Level(100L, 25L, 2),
                        new OrderBookSnapshot.Level(99L, 10L, 1),
                        new OrderBookSnapshot.Level(98L, 5L, 1)),
                List.of(
                        new OrderBookSnapshot.Level(101L, 30L, 3),
                        new OrderBookSnapshot.Level(102L, 5L, 1)));

        TradeView trade = TradeView.from(
                new TradeRecord(9L, 1, 100L, 2L, 200L, Side.BUY.code(),
                        1_700_000_000_000_000L),
                "BTC-USDT");
        KlineView kline = KlineView.from(
                new KlineSnapshot(1, KlineInterval.ONE_MINUTE, 1_699_999_980_000_000L,
                        100L, 102L, 99L, 101L, 10L, 1_009L, 4L),
                "BTC-USDT");

        String json = codec.write(
                OrderBookMessage.snapshot(snapshot, "BTC-USDT", 2, List.of(trade), List.of(kline)));

        assertThat(json)
                .contains("\"type\":\"orderbook\"")
                .contains("\"symbol\":\"BTC-USDT\"")
                .contains("\"depth\":2")
                .contains("\"version\":7")
                .contains("\"bids\":[{\"price\":100,\"quantity\":25,\"orderCount\":2},"
                        + "{\"price\":99,\"quantity\":10,\"orderCount\":1}]")
                .contains("\"asks\":[{\"price\":101,\"quantity\":30,\"orderCount\":3},"
                        + "{\"price\":102,\"quantity\":5,\"orderCount\":1}]")
                .contains("\"bestBid\":100")
                .contains("\"bestAsk\":101")
                .contains("\"trades\":[{\"tradeId\":9,\"symbol\":\"BTC-USDT\",\"price\":100,"
                        + "\"quantity\":2,\"amount\":200,\"takerSide\":\"BUY\","
                        + "\"executedAt\":\"2023-11-14T22:13:20Z\"}]")
                .contains("\"klines\":[{\"symbol\":\"BTC-USDT\",\"interval\":\"1m\","
                        + "\"bucketStart\":\"2023-11-14T22:13:00Z\"")
                .contains("\"closePrice\":101")
                .contains("\"timestamp\":\"2023-11-14T22:13:20Z\"")
                .doesNotContain("reason")
                .doesNotContain("98");
    }

    @Test
    void writesSubscriptionReceiptsAndErrors() {
        assertThat(codec.write(OrderBookMessage.subscribed("BTC-USDT", 20)))
                .contains("\"type\":\"subscribed\"", "\"symbol\":\"BTC-USDT\"", "\"depth\":20")
                .doesNotContain("bids");
        assertThat(codec.write(OrderBookMessage.unsubscribed()))
                .contains("\"type\":\"unsubscribed\"");
        assertThat(codec.write(OrderBookMessage.error("BTC-USDT", "SYMBOL_INVALID")))
                .contains("\"type\":\"error\"", "\"reason\":\"SYMBOL_INVALID\"");
    }
}
