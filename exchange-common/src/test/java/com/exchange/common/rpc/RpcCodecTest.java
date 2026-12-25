package com.exchange.common.rpc;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.exchange.common.api.OrderRequest;
import com.exchange.common.api.OrderResult;
import com.exchange.common.api.TradeFill;
import java.util.List;
import org.junit.jupiter.api.Test;

class RpcCodecTest {

    @Test
    void orderSubmitAndResultRoundTrip() {
        OrderRequest request = new OrderRequest(11L, 22L, 1, (byte) 0, (byte) 0, 100L, 5L, "c-11", 9L);
        OrderRequest decoded = OrderRpcCodec.decodeSubmit(OrderRpcCodec.encodeSubmit(request));
        assertThat(decoded).isEqualTo(request);

        OrderRequest market = new OrderRequest(
                12L, 23L, 1, (byte) 0, (byte) 1, 0L, 5L, "c-12", 10L, 5_250_000L);
        assertThat(OrderRpcCodec.decodeSubmit(OrderRpcCodec.encodeSubmit(market)))
                .isEqualTo(market);

        TradeFill fill = new TradeFill(900L, 1, 100L, 5L, 11L, 12L, (byte) 0);
        OrderResult result = new OrderResult(
                true, (byte) 0, 11L, 22L, 1, (byte) 0, 100L, 5L, 5L, 0L, (byte) 2,
                List.of(fill));
        OrderResult roundTrip = OrderRpcCodec.decodeResult(OrderRpcCodec.encodeResult(result));
        assertThat(roundTrip.accepted()).isTrue();
        assertThat(roundTrip.trades()).hasSize(1);
        assertThat(roundTrip.trades().get(0)).isEqualTo(fill);
    }

    @Test
    void correlatedResultFrameRoundTrip() {
        TradeFill fill = new TradeFill(901L, 2, 20L, 5L, 12L, 13L, (byte) 1);
        OrderResult result = new OrderResult(
                true, (byte) 0, 12L, 33L, 2, (byte) 1, 20L, 5L, 5L, 0L, (byte) 2, List.of(fill));
        OrderRpcCodec.CorrelatedResult frame = OrderRpcCodec.decodeResultFrame(
                OrderRpcCodec.encodeResultFrame(7_001L, result));
        assertThat(frame.correlationId()).isEqualTo(7_001L);
        assertThat(frame.result().orderId()).isEqualTo(12L);
        assertThat(frame.result().trades()).containsExactly(fill);
        assertThatThrownBy(() -> OrderRpcCodec.decodeResultFrame(new byte[3]))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void orderIngressMessagesRoundTrip() {
        OrderRequest request = new OrderRequest(
                50001L, 10001L, 100, (byte) 0, (byte) 0, 100_000L, 10L, "c-50001", 123L);
        OrderIngressCodec.Message newOrder = OrderIngressCodec.decode(
                OrderIngressCodec.encodeNewOrder(71L, request));
        assertThat(newOrder).isInstanceOf(OrderIngressCodec.NewOrder.class);
        OrderIngressCodec.NewOrder decodedNewOrder = (OrderIngressCodec.NewOrder) newOrder;
        assertThat(decodedNewOrder.correlationId()).isEqualTo(71L);
        assertThat(decodedNewOrder.request()).isEqualTo(request);

        // 市价买入预算 amount 随 NEW_ORDER 尾部传输；旧消息无尾字段按 0 兼容。
        OrderRequest market = new OrderRequest(
                50002L, 10002L, 100, (byte) 0, (byte) 1, 0L, 10L, "m-1", 124L, 9_999L);
        byte[] encodedMarket = OrderIngressCodec.encodeNewOrder(72L, market);
        assertThat(((OrderIngressCodec.NewOrder) OrderIngressCodec.decode(encodedMarket))
                .request()).isEqualTo(market);
        byte[] legacy = java.util.Arrays.copyOf(encodedMarket, encodedMarket.length - Long.BYTES);
        OrderRequest legacyDecoded = ((OrderIngressCodec.NewOrder)
                OrderIngressCodec.decode(legacy)).request();
        assertThat(legacyDecoded.amount()).isZero();
        assertThat(legacyDecoded.orderId()).isEqualTo(50002L);

        OrderIngressCodec.Message cancel = OrderIngressCodec.decode(
                OrderIngressCodec.encodeCancel(72L, 50001L, 10001L, 100));
        assertThat(cancel).isEqualTo(new OrderIngressCodec.Cancel(72L, 50001L, 10001L, 100));

        OrderIngressCodec.Message freezeAck = OrderIngressCodec.decode(
                OrderIngressCodec.encodeFreezeAck(50001L, 50001L, 10001L, 100, (byte) 0, 4));
        assertThat(freezeAck).isEqualTo(
                new OrderIngressCodec.FreezeAck(50001L, 50001L, 10001L, 100, (byte) 0, 4));
    }

    @Test
    void orderIngressDirectSliceDecodeMatchesStreamDecodeIncludingModifiedUtf8() {
        OrderRequest request = new OrderRequest(
                50001L, 10001L, 100, (byte) 1, (byte) 0, 100_000L, 10L,
                "c-订单-😀-ok", 123L);
        byte[] newOrder = OrderIngressCodec.encodeNewOrder(71L, request);
        byte[] cancel = OrderIngressCodec.encodeCancel(72L, 50001L, 10001L, 100);
        byte[] freezeAck = OrderIngressCodec.encodeFreezeAck(
                50001L, 50001L, 10001L, 100, (byte) 0, 4);

        assertThat(OrderIngressCodec.decode(newOrder))
                .isEqualTo(new OrderIngressCodec.NewOrder(71L, request));
        assertThat(OrderIngressCodec.decode(cancel))
                .isEqualTo(new OrderIngressCodec.Cancel(72L, 50001L, 10001L, 100));
        assertThat(OrderIngressCodec.decode(freezeAck))
                .isEqualTo(new OrderIngressCodec.FreezeAck(
                        50001L, 50001L, 10001L, 100, (byte) 0, 4));

        // 从切片直接解码（批次信封内 payload 不在独立 byte[] 中）。
        for (byte[] payload : new byte[][] {newOrder, cancel, freezeAck}) {
            byte[] framed = new byte[payload.length + 5];
            System.arraycopy(payload, 0, framed, 2, payload.length);
            framed[0] = 99;
            framed[framed.length - 1] = 99;
            assertThat(OrderIngressCodec.decode(framed, 2, payload.length))
                    .isEqualTo(OrderIngressCodec.decode(payload));
        }

        assertThatThrownBy(() -> OrderIngressCodec.decode(newOrder, 0, newOrder.length - 1))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> OrderIngressCodec.decode(cancel, 0, cancel.length - 1))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> OrderIngressCodec.decode(freezeAck, 0, freezeAck.length - 1))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> OrderIngressCodec.decode(new byte[] {99}))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> OrderIngressCodec.decode(newOrder, 1, newOrder.length))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void orderIngressRoutingHeaderMatchesFullDecodeWithoutFullParse() {
        OrderRequest request = new OrderRequest(
                50001L, 10001L, 100, (byte) 0, (byte) 0, 100_000L, 10L,
                "blt-btc_buy-client-order-id", 123L);
        byte[] newOrder = OrderIngressCodec.encodeNewOrder(71L, request);
        byte[] cancel = OrderIngressCodec.encodeCancel(72L, 50001L, 10001L, 100);
        byte[] freezeAck = OrderIngressCodec.encodeFreezeAck(
                50001L, 50001L, 10001L, 100, (byte) 0, 4);

        assertThat(OrderIngressCodec.ROUTING_HEADER_LENGTH).isEqualTo(29);
        assertThat(OrderIngressCodec.ROUTING_SYMBOL_ID_OFFSET).isEqualTo(25);
        assertThat(OrderIngressCodec.type(newOrder)).isEqualTo(OrderIngressCodec.TYPE_NEW_ORDER);
        assertThat(OrderIngressCodec.symbolId(newOrder)).isEqualTo(100);
        assertThat(OrderIngressCodec.type(cancel)).isEqualTo(OrderIngressCodec.TYPE_CANCEL);
        assertThat(OrderIngressCodec.symbolId(cancel)).isEqualTo(100);
        assertThat(OrderIngressCodec.type(freezeAck))
                .isEqualTo(OrderIngressCodec.TYPE_FREEZE_ACK);
        assertThat(OrderIngressCodec.symbolId(freezeAck)).isEqualTo(100);
        // 路由头与完整 decode 对 type/symbolId 的定义一致（symbolId 之后还有可变长 clientOrderId）。
        assertThat(OrderIngressCodec.symbolId(
                OrderIngressCodec.encodeNewOrder(73L, new OrderRequest(
                        50002L, 10002L, 2_000, (byte) 1, (byte) 0, 1L, 1L, "", 1L))))
                .isEqualTo(2_000);

        assertThatThrownBy(() -> OrderIngressCodec.type(new byte[28]))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> OrderIngressCodec.symbolId(new byte[28]))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> OrderIngressCodec.type(null))
                .isInstanceOf(IllegalArgumentException.class);
        byte[] removedType = new byte[29];
        removedType[0] = 4;
        assertThatThrownBy(() -> OrderIngressCodec.type(removedType))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void accountCommandsRoundTrip() {
        AccountCommandCodec.Command freeze = AccountCommandCodec.decode(
                AccountCommandCodec.encodeFreeze(101L, 1L, 11L, 1, 1, 1_000L));
        assertThat(freeze).isEqualTo(
                new AccountCommandCodec.Freeze(101L, 1L, 11L, 1, 1, 1_000L));

        AccountCommandCodec.Command release = AccountCommandCodec.decode(
                AccountCommandCodec.encodeRelease(101L, 1L, 1, 400L));
        assertThat(release).isEqualTo(new AccountCommandCodec.Release(101L, 1L, 1, 400L));

        AccountCommandCodec.Command settle = AccountCommandCodec.decode(
                AccountCommandCodec.encodeSettleFill(
                        101L, 900L, 1L, 1, 1_000L, 0, 5L));
        assertThat(settle).isEqualTo(new AccountCommandCodec.SettleFill(
                101L, 900L, 1L, 1, 1_000L, 0, 5L));

        AccountCommandCodec.Command deposit = AccountCommandCodec.decode(
                AccountCommandCodec.encodeDeposit(31L, 1_000_001L, 1, 1_000_000L));
        assertThat(deposit).isEqualTo(
                new AccountCommandCodec.Deposit(31L, 1_000_001L, 1, 1_000_000L));
    }

    @Test
    void accountCommandFastRoutingHeaderMatchesDecode() {
        byte[] freeze = AccountCommandCodec.encodeFreeze(101L, 1L, 11L, 1, 1, 1_000L);
        assertThat(AccountCommandCodec.type(freeze))
                .isEqualTo(AccountCommandCodec.TYPE_FREEZE);
        assertThat(AccountCommandCodec.userId(freeze)).isEqualTo(101L);

        byte[] release = AccountCommandCodec.encodeRelease(102L, 2L, 1, 400L);
        assertThat(AccountCommandCodec.type(release))
                .isEqualTo(AccountCommandCodec.TYPE_RELEASE);
        assertThat(AccountCommandCodec.userId(release)).isEqualTo(102L);

        byte[] settle = AccountCommandCodec.encodeSettleFill(
                103L, 900L, 3L, 1, 1_000L, 0, 5L);
        assertThat(AccountCommandCodec.type(settle))
                .isEqualTo(AccountCommandCodec.TYPE_SETTLE_FILL);
        assertThat(AccountCommandCodec.userId(settle)).isEqualTo(103L);

        byte[] deposit = AccountCommandCodec.encodeDeposit(
                31L, 1_000_001L, 1, 1_000_000L);
        assertThat(AccountCommandCodec.type(deposit))
                .isEqualTo(AccountCommandCodec.TYPE_DEPOSIT);
        assertThat(AccountCommandCodec.userId(deposit)).isEqualTo(1_000_001L);

        assertThatThrownBy(() -> AccountCommandCodec.type(new byte[] {99}))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> AccountCommandCodec.userId(new byte[] {99}))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> AccountCommandCodec.type(new byte[0]))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> AccountCommandCodec.userId(new byte[0]))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> AccountCommandCodec.userId(
                java.util.Arrays.copyOf(freeze, 1)))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void depositAckRoundTrip() {
        AccountCommandCodec.DepositAck ack = AccountCommandCodec.decodeDepositAck(
                AccountCommandCodec.encodeDepositAck(31L, (byte) 0, 1, 1_000_000L));
        assertThat(ack.correlationId()).isEqualTo(31L);
        assertThat(ack.result()).isZero();
        assertThat(ack.accountId()).isEqualTo(1);
        assertThat(ack.available()).isEqualTo(1_000_000L);
    }

    @Test
    void rejectsUnknownMessageType() {
        assertThatThrownBy(() -> OrderIngressCodec.decode(new byte[] {99}))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> OrderIngressCodec.decode(new byte[] {4}))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> OrderIngressCodec.decode(new byte[] {5}))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> AccountCommandCodec.decode(new byte[] {99}))
                .isInstanceOf(IllegalArgumentException.class);
    }
}
