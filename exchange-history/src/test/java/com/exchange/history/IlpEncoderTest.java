package com.exchange.history;

import static org.assertj.core.api.Assertions.assertThat;

import com.exchange.common.history.FundsFlowRecord;
import com.exchange.common.history.HistoryEvent;
import com.exchange.common.history.OrderHistoryRecord;
import com.exchange.common.history.TradeHistoryRecord;
import com.exchange.common.kline.Kline;
import com.exchange.common.kline.KlineAnchor;
import com.exchange.common.kline.KlineInterval;
import java.util.Map;
import org.junit.jupiter.api.Test;

class IlpEncoderTest {

    private static final long TS = 1_700_000_000_000_000L;

    private final IlpEncoder encoder = new IlpEncoder(config());

    private static QuestDbConfig config() {
        return new QuestDbConfig("localhost", 19000, 18812, 19009, "admin", "quest", "qdb_matching_flash",
                true, 65_536, 1_000, 500, 2_000, 2_000,
                Map.of(1, "BTCUSDT"), Map.of(0, "BTC", 1, "USDT"), false);
    }

    @Test
    void tradeLineUsesTagsForSymbolAndFieldsForIds() {
        HistoryEvent event = new HistoryEvent();
        event.kind = HistoryEvent.TRADE;
        event.tsMicros = TS;
        event.tradeId = 11L;
        event.symbolId = 1;
        event.price = 100L;
        event.quantity = 2L;
        event.amount = 200L;
        event.takerOrderId = 7L;
        event.makerOrderId = 8L;
        event.takerSide = 0;

        StringBuilder out = new StringBuilder();
        encoder.encode(event, out);

        assertThat(out.toString()).isEqualTo(
                "mf_trade,symbol=BTCUSDT,taker_side=BUY trade_id=11i,price=100i,quantity=2i,amount=200i,"
                        + "taker_order_id=7i,maker_order_id=8i 1700000000000000000\n");
    }

    @Test
    void dedicatedTradeHistoryLineWritesMatchingTradeTable() {
        TradeHistoryRecord record = new TradeHistoryRecord(
                11L, 1, 100L, 2L, 200L, 7L, 8L, (byte) 0, TS);
        StringBuilder out = new StringBuilder();

        encoder.encodeTradeHistory(record, out);

        assertThat(out.toString()).isEqualTo(
                "mf_trade,symbol=BTCUSDT,taker_side=BUY trade_id=11i,price=100i,quantity=2i,amount=200i,"
                        + "taker_order_id=7i,maker_order_id=8i 1700000000000000000\n");
    }

    @Test
    void orderLineCarriesStableCreatedAtAndUpdatedAtField() {
        HistoryEvent event = new HistoryEvent();
        event.kind = HistoryEvent.ORDER;
        event.tsMicros = TS;
        event.updatedAtMicros = TS + 5_000L;
        event.orderId = 42L;
        event.userId = 101L;
        event.symbolId = 1;
        event.side = 1;
        event.status = 2;
        event.price = 99L;
        event.quantity = 10L;
        event.filledQuantity = 10L;
        event.remainingQuantity = 0L;

        StringBuilder out = new StringBuilder();
        encoder.encode(event, out);

        assertThat(out.toString()).isEqualTo(
                "mf_order,symbol=BTCUSDT,side=SELL,status=FILLED order_id=42i,user_id=101i,price=99i,"
                        + "quantity=10i,filled_quantity=10i,remaining_quantity=0i,"
                        + "updated_at=1700000000005000t 1700000000000000000\n");
    }

    @Test
    void rejectLineUsesReasonTag() {
        HistoryEvent event = new HistoryEvent();
        event.kind = HistoryEvent.REJECT;
        event.tsMicros = TS;
        event.orderId = 5L;
        event.userId = 101L;
        event.symbolId = 1;
        event.side = 0;
        event.reason = 3;
        event.price = 100L;
        event.quantity = 1L;

        StringBuilder out = new StringBuilder();
        encoder.encode(event, out);

        assertThat(out.toString()).isEqualTo(
                "mf_reject,symbol=BTCUSDT,side=BUY,reason=INSUFFICIENT_FUNDS order_id=5i,user_id=101i,"
                        + "price=100i,quantity=1i 1700000000000000000\n");
    }

    @Test
    void fundsFlowLineUsesAccountAndOpTags() {
        HistoryEvent event = new HistoryEvent();
        event.kind = HistoryEvent.FUNDS;
        event.tsMicros = TS;
        event.eventId = 3L;
        event.userId = 101L;
        event.accountId = 1;
        event.op = 2;
        event.orderId = 9L;
        event.amount = 1_000L;
        event.availableAfter = 999_000L;
        event.frozenAfter = 1_000L;

        StringBuilder out = new StringBuilder();
        encoder.encode(event, out);

        assertThat(out.toString()).isEqualTo(
                "mf_funds_flow,account=USDT,op=FREEZE event_id=3i,user_id=101i,order_id=9i,trade_id=0i,"
                        + "amount=1000i,available_after=999000i,frozen_after=1000i 1700000000000000000\n");
    }

    @Test
    void dedicatedFundsFlowLineWritesAccountFlowTable() {
        FundsFlowRecord record = new FundsFlowRecord(
                3L, 101L, 1, (byte) 2, 9L, 0L,
                1_000L, 999_000L, 1_000L, TS);
        StringBuilder out = new StringBuilder();

        encoder.encodeFundsFlow(record, out);

        assertThat(out.toString()).isEqualTo(
                "mf_funds_flow,account=USDT,op=FREEZE event_id=3i,user_id=101i,order_id=9i,trade_id=0i,"
                        + "amount=1000i,available_after=999000i,frozen_after=1000i "
                        + "1700000000000000000\n");
    }

    @Test
    void symbolFallsBackToIdWhenNotConfigured() {
        HistoryEvent event = new HistoryEvent();
        event.kind = HistoryEvent.TRADE;
        event.tsMicros = TS;
        event.tradeId = 1L;
        event.symbolId = 9;
        event.price = 1L;
        event.quantity = 1L;
        event.amount = 1L;
        event.takerSide = 0;

        StringBuilder out = new StringBuilder();
        encoder.encode(event, out);

        assertThat(out).startsWith("mf_trade,symbol=SYMBOL-9");
    }

    @Test
    void escapeQuotesValuesContainingProtocolSeparators() {
        StringBuilder out = new StringBuilder();
        IlpEncoder.escape(out, "a b,c=d\"e");
        assertThat(out.toString()).isEqualTo("\"a b,c=d\\\"e\"");
    }

    @Test
    void encoderIgnoresFlushMarkers() {
        HistoryEvent event = new HistoryEvent();
        event.kind = HistoryEvent.FLUSH;
        StringBuilder out = new StringBuilder();
        encoder.encode(event, out);
        assertThat(out).isEmpty();
    }

    @Test
    void orderHistoryLineGoesToDedicatedOrderHistoryTable() {
        OrderHistoryRecord record = new OrderHistoryRecord(
                42L, 101L, 1, (byte) 1, (byte) 2,
                99L, 10L, 10L, 0L, TS, TS + 5_000L);
        StringBuilder out = new StringBuilder();

        encoder.encodeOrderHistory(record, out);

        assertThat(out.toString()).isEqualTo(
                "order_history,symbol=BTCUSDT,side=SELL,status=FILLED "
                        + "order_id=42i,user_id=101i,price=99i,quantity=10i,"
                        + "filled_quantity=10i,remaining_quantity=0i,"
                        + "updated_at=1700000000005000t 1700000000000000000\n");
    }

    @Test
    void schemaDefinesDedicatedOrderHistoryTable() {
        assertThat(HistorySchema.ddl()).anySatisfy(sql ->
                assertThat(sql).startsWith("create table if not exists order_history ("));
    }

    @Test
    void klineLineGoesToDedicatedMfKlineTable() {
        Kline kline = new Kline(
                1, "BTCUSDT", KlineInterval.ONE_MINUTE, TS,
                100L, 102L, 99L, 101L, 10L, 1_009L, 4L, 1, 123L);
        StringBuilder out = new StringBuilder();

        encoder.encodeKline(kline, TS + 5_000L, out);

        assertThat(out.toString()).isEqualTo(
                "mf_kline,symbol=BTCUSDT,bar_interval=1m symbol_id=1i,open_price=100i,"
                        + "high_price=102i,low_price=99i,close_price=101i,volume=10i,"
                        + "amount=1009i,trade_count=4i,source_slot=1i,source_position=123i,"
                        + "updated_at=1700000000005000t 1700000000000000000\n");
    }

    @Test
    void klineAnchorLineUsesFixedAnchorKeyTimestamp() {
        KlineAnchor anchor = new KlineAnchor(1, "BTCUSDT", KlineInterval.ONE_MINUTE, TS);
        StringBuilder out = new StringBuilder();

        encoder.encodeKlineAnchor(anchor, TS + 5_000L, out);

        assertThat(out.toString()).isEqualTo(
                "mf_kline_anchor,symbol=BTCUSDT,bar_interval=1m symbol_id=1i,"
                        + "bucket_start=1700000000000000t,updated_at=1700000000005000t "
                        + "1700000000000000000\n");
    }

    @Test
    void schemaDefinesKlineAndAnchorTables() {
        assertThat(HistorySchema.ddl()).anySatisfy(sql ->
                assertThat(sql).startsWith("create table if not exists mf_kline ("));
        assertThat(HistorySchema.ddl()).anySatisfy(sql ->
                assertThat(sql).startsWith("create table if not exists mf_kline_anchor ("));
    }
}
