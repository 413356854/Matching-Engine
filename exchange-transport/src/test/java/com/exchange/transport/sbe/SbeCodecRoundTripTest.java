package com.exchange.transport.sbe;

import static org.assertj.core.api.Assertions.assertThat;

import org.agrona.concurrent.UnsafeBuffer;
import org.junit.jupiter.api.Test;

/** SBE v1 codec round-trip tests (all 11 messages). */
class SbeCodecRoundTripTest {

    private final UnsafeBuffer buffer = new UnsafeBuffer(new byte[1024]);
    private final MessageHeaderEncoder headerEncoder = new MessageHeaderEncoder();
    private final MessageHeaderDecoder headerDecoder = new MessageHeaderDecoder();

    private MessageHeaderDecoder readHeader() {
        headerDecoder.wrap(buffer, 0);
        return headerDecoder;
    }

    @Test
    void newOrderRoundTrip() {
        NewOrderEncoder encoder = new NewOrderEncoder().wrapAndApplyHeader(buffer, 0, headerEncoder);
        encoder.orderId(1001L)
                .userId(2001L)
                .symbolId(7)
                .side(Side.BUY)
                .orderType(OrderType.LIMIT)
                .price(12_345L)
                .quantity(99L)
                .timestamp(1_700_000_000_000L)
                .amount(777L)
                .clientOrderId("client-订单-001");
        int totalLength = MessageHeaderEncoder.ENCODED_LENGTH + encoder.encodedLength();

        MessageHeaderDecoder header = readHeader();
        assertThat(header.templateId()).isEqualTo(NewOrderEncoder.TEMPLATE_ID);
        assertThat(header.blockLength()).isEqualTo(NewOrderEncoder.BLOCK_LENGTH);
        NewOrderDecoder decoder = new NewOrderDecoder().wrap(
                buffer, MessageHeaderEncoder.ENCODED_LENGTH, header.blockLength(), header.version());
        assertThat(decoder.orderId()).isEqualTo(1001L);
        assertThat(decoder.userId()).isEqualTo(2001L);
        assertThat(decoder.symbolId()).isEqualTo(7);
        assertThat(decoder.side()).isEqualTo(Side.BUY);
        assertThat(decoder.orderType()).isEqualTo(OrderType.LIMIT);
        assertThat(decoder.price()).isEqualTo(12_345L);
        assertThat(decoder.quantity()).isEqualTo(99L);
        assertThat(decoder.timestamp()).isEqualTo(1_700_000_000_000L);
        assertThat(decoder.amount()).isEqualTo(777L);
        assertThat(decoder.clientOrderId()).isEqualTo("client-订单-001");
        assertThat(totalLength).isEqualTo(MessageHeaderEncoder.ENCODED_LENGTH + decoder.encodedLength());
    }

    @Test
    void cancelOrderRoundTrip() {
        CancelOrderEncoder encoder = new CancelOrderEncoder().wrapAndApplyHeader(buffer, 0, headerEncoder);
        encoder.orderId(1002L).userId(2002L).symbolId(3).timestamp(11L).clientOrderId("c-2");
        MessageHeaderDecoder header = readHeader();
        CancelOrderDecoder decoder = new CancelOrderDecoder().wrap(
                buffer, MessageHeaderEncoder.ENCODED_LENGTH, header.blockLength(), header.version());
        assertThat(decoder.orderId()).isEqualTo(1002L);
        assertThat(decoder.userId()).isEqualTo(2002L);
        assertThat(decoder.symbolId()).isEqualTo(3);
        assertThat(decoder.timestamp()).isEqualTo(11L);
        assertThat(decoder.clientOrderId()).isEqualTo("c-2");
    }

    @Test
    void modifyOrderRoundTrip() {
        ModifyOrderEncoder encoder = new ModifyOrderEncoder().wrapAndApplyHeader(buffer, 0, headerEncoder);
        encoder.orderId(1003L).userId(2003L).symbolId(4).price(500L).quantity(9L).timestamp(12L);
        MessageHeaderDecoder header = readHeader();
        ModifyOrderDecoder decoder = new ModifyOrderDecoder().wrap(
                buffer, MessageHeaderEncoder.ENCODED_LENGTH, header.blockLength(), header.version());
        assertThat(decoder.orderId()).isEqualTo(1003L);
        assertThat(decoder.price()).isEqualTo(500L);
        assertThat(decoder.quantity()).isEqualTo(9L);
    }

    @Test
    void orderAcceptedRoundTrip() {
        OrderAcceptedEncoder encoder = new OrderAcceptedEncoder().wrapAndApplyHeader(buffer, 0, headerEncoder);
        encoder.orderId(1004L).userId(2004L).symbolId(5).side(Side.SELL)
                .orderType(OrderType.LIMIT).price(600L).quantity(8L).timestamp(13L);
        MessageHeaderDecoder header = readHeader();
        OrderAcceptedDecoder decoder = new OrderAcceptedDecoder().wrap(
                buffer, MessageHeaderEncoder.ENCODED_LENGTH, header.blockLength(), header.version());
        assertThat(decoder.orderId()).isEqualTo(1004L);
        assertThat(decoder.side()).isEqualTo(Side.SELL);
        assertThat(decoder.price()).isEqualTo(600L);
    }

    @Test
    void orderRejectedRoundTrip() {
        OrderRejectedEncoder encoder = new OrderRejectedEncoder().wrapAndApplyHeader(buffer, 0, headerEncoder);
        encoder.orderId(1005L).userId(2005L).symbolId(6)
                .reason(RejectReason.INSUFFICIENT_FUNDS).timestamp(14L);
        MessageHeaderDecoder header = readHeader();
        OrderRejectedDecoder decoder = new OrderRejectedDecoder().wrap(
                buffer, MessageHeaderEncoder.ENCODED_LENGTH, header.blockLength(), header.version());
        assertThat(decoder.reason()).isEqualTo(RejectReason.INSUFFICIENT_FUNDS);
    }

    @Test
    void orderUpdateRoundTrip() {
        OrderUpdateEncoder encoder = new OrderUpdateEncoder().wrapAndApplyHeader(buffer, 0, headerEncoder);
        encoder.orderId(1006L).userId(2006L).symbolId(7)
                .status(OrderStatus.PARTIALLY_FILLED).filledQuantity(3L).remainingQuantity(7L)
                .price(700L).timestamp(15L);
        MessageHeaderDecoder header = readHeader();
        OrderUpdateDecoder decoder = new OrderUpdateDecoder().wrap(
                buffer, MessageHeaderEncoder.ENCODED_LENGTH, header.blockLength(), header.version());
        assertThat(decoder.status()).isEqualTo(OrderStatus.PARTIALLY_FILLED);
        assertThat(decoder.filledQuantity()).isEqualTo(3L);
        assertThat(decoder.remainingQuantity()).isEqualTo(7L);
    }

    @Test
    void tradeRoundTrip() {
        TradeEncoder encoder = new TradeEncoder().wrapAndApplyHeader(buffer, 0, headerEncoder);
        encoder.tradeId(9001L).symbolId(7).price(800L).quantity(5L)
                .takerOrderId(1007L).makerOrderId(1008L).takerSide(Side.BUY).timestamp(16L);
        MessageHeaderDecoder header = readHeader();
        TradeDecoder decoder = new TradeDecoder().wrap(
                buffer, MessageHeaderEncoder.ENCODED_LENGTH, header.blockLength(), header.version());
        assertThat(decoder.tradeId()).isEqualTo(9001L);
        assertThat(decoder.takerOrderId()).isEqualTo(1007L);
        assertThat(decoder.makerOrderId()).isEqualTo(1008L);
        assertThat(decoder.takerSide()).isEqualTo(Side.BUY);
    }

    @Test
    void freezeRequestRoundTrip() {
        FreezeRequestEncoder encoder = new FreezeRequestEncoder().wrapAndApplyHeader(buffer, 0, headerEncoder);
        encoder.freezeId(3001L).orderId(1009L).userId(2009L).symbolId(7)
                .side(Side.BUY).price(900L).quantity(4L).timestamp(17L);
        MessageHeaderDecoder header = readHeader();
        FreezeRequestDecoder decoder = new FreezeRequestDecoder().wrap(
                buffer, MessageHeaderEncoder.ENCODED_LENGTH, header.blockLength(), header.version());
        assertThat(decoder.freezeId()).isEqualTo(3001L);
        assertThat(decoder.orderId()).isEqualTo(1009L);
        assertThat(decoder.side()).isEqualTo(Side.BUY);
    }

    @Test
    void freezeAckRoundTrip() {
        FreezeAckEncoder encoder = new FreezeAckEncoder().wrapAndApplyHeader(buffer, 0, headerEncoder);
        encoder.freezeId(3002L).orderId(1010L).userId(2010L)
                .accepted((short) 1).reason(RejectReason.NONE).timestamp(18L);
        MessageHeaderDecoder header = readHeader();
        FreezeAckDecoder decoder = new FreezeAckDecoder().wrap(
                buffer, MessageHeaderEncoder.ENCODED_LENGTH, header.blockLength(), header.version());
        assertThat(decoder.freezeId()).isEqualTo(3002L);
        assertThat(decoder.accepted()).isEqualTo((short) 1);
        assertThat(decoder.reason()).isEqualTo(RejectReason.NONE);
    }

    @Test
    void settlementRequestRoundTrip() {
        SettlementRequestEncoder encoder = new SettlementRequestEncoder().wrapAndApplyHeader(buffer, 0, headerEncoder);
        encoder.settlementId(4001L).tradeId(9002L).symbolId(7)
                .takerOrderId(1011L).makerOrderId(1012L)
                .takerUserId(2011L).makerUserId(2012L)
                .price(1000L).quantity(2L).takerSide(Side.SELL).timestamp(19L);
        MessageHeaderDecoder header = readHeader();
        SettlementRequestDecoder decoder = new SettlementRequestDecoder().wrap(
                buffer, MessageHeaderEncoder.ENCODED_LENGTH, header.blockLength(), header.version());
        assertThat(decoder.settlementId()).isEqualTo(4001L);
        assertThat(decoder.tradeId()).isEqualTo(9002L);
        assertThat(decoder.takerUserId()).isEqualTo(2011L);
        assertThat(decoder.makerUserId()).isEqualTo(2012L);
        assertThat(decoder.takerSide()).isEqualTo(Side.SELL);
    }

    @Test
    void settlementAckRoundTrip() {
        SettlementAckEncoder encoder = new SettlementAckEncoder().wrapAndApplyHeader(buffer, 0, headerEncoder);
        encoder.tradeId(9003L).accepted((short) 0).reason(RejectReason.INVALID_ORDER).timestamp(20L);
        MessageHeaderDecoder header = readHeader();
        SettlementAckDecoder decoder = new SettlementAckDecoder().wrap(
                buffer, MessageHeaderEncoder.ENCODED_LENGTH, header.blockLength(), header.version());
        assertThat(decoder.tradeId()).isEqualTo(9003L);
        assertThat(decoder.accepted()).isEqualTo((short) 0);
        assertThat(decoder.reason()).isEqualTo(RejectReason.INVALID_ORDER);
    }
}