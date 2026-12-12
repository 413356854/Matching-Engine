package com.exchange.common.rpc;

import static org.assertj.core.api.Assertions.assertThat;

import com.exchange.common.api.OrderRequest;
import com.exchange.common.api.OrderResult;
import com.exchange.common.api.TradeFill;
import org.junit.jupiter.api.Test;

class RpcCodecTest {

    @Test
    void orderSubmitAndResultRoundTrip() {
        OrderRequest request = new OrderRequest(11L, 22L, 1, (byte) 0, (byte) 0, 100L, 5L, "c-11", 9L);
        OrderRequest decoded = OrderRpcCodec.decodeSubmit(OrderRpcCodec.encodeSubmit(request));
        assertThat(decoded).isEqualTo(request);

        TradeFill fill = new TradeFill(900L, 1, 100L, 5L, 11L, 12L, (byte) 0);
        OrderResult result = new OrderResult(
                true, (byte) 0, 11L, 22L, 1, (byte) 0, 100L, 5L, 5L, 0L, (byte) 2,
                java.util.List.of(fill));
        OrderResult roundTrip = OrderRpcCodec.decodeResult(OrderRpcCodec.encodeResult(result));
        assertThat(roundTrip.accepted()).isTrue();
        assertThat(roundTrip.trades()).hasSize(1);
        assertThat(roundTrip.trades().get(0)).isEqualTo(fill);
    }

    @Test
    void accountFreezeReleaseSettleRoundTrip() {
        AccountRpcCodec.Request freeze = AccountRpcCodec.decode(
                AccountRpcCodec.encodeFreeze(101L, 1L, 11L, 1, (byte) 0, 100L, 5L));
        assertThat(freeze.type()).isEqualTo(AccountRpcCodec.TYPE_FREEZE);
        assertThat(freeze.accountId()).isEqualTo(101L);
        assertThat(freeze.quantity()).isEqualTo(5L);

        AccountRpcCodec.Request release = AccountRpcCodec.decode(
                AccountRpcCodec.encodeRelease(101L, 1L));
        assertThat(release.accountId()).isEqualTo(101L);
        assertThat(release.orderId()).isEqualTo(1L);

        AccountRpcCodec.Request settle = AccountRpcCodec.decode(AccountRpcCodec.encodeSettle(
                900L, 1, 1L, 2L, 101L, 202L, 100L, 5L, (byte) 0));
        assertThat(settle.type()).isEqualTo(AccountRpcCodec.TYPE_SETTLE);
        assertThat(settle.tradeId()).isEqualTo(900L);
        assertThat(settle.takerOrderId()).isEqualTo(1L);
        assertThat(settle.makerOrderId()).isEqualTo(2L);
        assertThat(settle.takerAccountId()).isEqualTo(101L);
        assertThat(settle.makerAccountId()).isEqualTo(202L);
        assertThat(settle.price()).isEqualTo(100L);
        assertThat(settle.quantity()).isEqualTo(5L);
    }
}