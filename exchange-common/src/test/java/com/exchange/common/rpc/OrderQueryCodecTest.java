package com.exchange.common.rpc;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.exchange.common.api.OrderQueryRequest;
import com.exchange.common.api.OrderQueryResult;
import com.exchange.common.api.OrderSummary;
import com.exchange.common.market.OrderStatus;
import com.exchange.common.market.Side;
import java.util.List;
import org.junit.jupiter.api.Test;

class OrderQueryCodecTest {

    @Test
    void requestRoundTrip() {
        OrderQueryRequest query = new OrderQueryRequest(10L, 2, 0b100001, 40, 20);
        byte[] encoded = OrderQueryCodec.encodeRequest(
                77L, OrderQueryCodec.Scope.USER, query);

        OrderQueryCodec.Request decoded = OrderQueryCodec.decodeRequest(encoded);

        assertThat(decoded.correlationId()).isEqualTo(77L);
        assertThat(decoded.scope()).isEqualTo(OrderQueryCodec.Scope.USER);
        assertThat(decoded.query()).isEqualTo(query);

        byte[] adminEncoded = OrderQueryCodec.encodeRequest(
                78L, OrderQueryCodec.Scope.ADMIN, query);
        OrderQueryCodec.Request adminDecoded = OrderQueryCodec.decodeRequest(adminEncoded);
        assertThat(adminDecoded.scope()).isEqualTo(OrderQueryCodec.Scope.ADMIN);
        assertThat(adminDecoded.query()).isEqualTo(query);
    }

    @Test
    void responseRoundTrip() {
        OrderSummary first = new OrderSummary(
                9L, 10L, 1, Side.SELL.code(), 100L, 5L, 2L, 3L,
                OrderStatus.PARTIALLY_FILLED.code(), 1_000_000L);
        OrderSummary second = new OrderSummary(
                8L, 20L, 2, Side.BUY.code(), 200L, 1L, 0L, 1L,
                OrderStatus.FREEZE_PENDING.code(), 2_000_000L);
        OrderQueryResult result = new OrderQueryResult(List.of(first, second), 5);

        byte[] encoded = OrderQueryCodec.encodeResponse(88L, result);

        OrderQueryCodec.Response decoded = OrderQueryCodec.decodeResponse(encoded);
        assertThat(decoded.correlationId()).isEqualTo(88L);
        assertThat(decoded.result().total()).isEqualTo(5);
        assertThat(decoded.result().orders()).containsExactly(first, second);
    }

    @Test
    void rejectsBadMagicOrTruncatedPayload() {
        assertThatThrownBy(() -> OrderQueryCodec.decodeRequest(new byte[4]))
                .isInstanceOf(IllegalArgumentException.class);
        byte[] encoded = OrderQueryCodec.encodeRequest(
                1L, OrderQueryCodec.Scope.ADMIN, new OrderQueryRequest(0L, 0, 0, 0, 10));
        encoded[0] = 0;
        assertThatThrownBy(() -> OrderQueryCodec.decodeRequest(encoded))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> OrderQueryCodec.decodeResponse(encoded))
                .isInstanceOf(IllegalArgumentException.class);
    }
}
