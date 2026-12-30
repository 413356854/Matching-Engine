package com.exchange.common.rpc;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.exchange.common.api.OrderRequest;
import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.util.Arrays;
import org.junit.jupiter.api.Test;

/** OrderIngressCodec 直写复用缓冲路径：字节必须与旧 DataOutputStream/BOAS 实现逐字节一致。 */
class OrderIngressCodecEncodeTest {

    private static byte[] legacyNewOrder(long correlationId, OrderRequest request) throws Exception {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        try (DataOutputStream out = new DataOutputStream(bytes)) {
            out.writeByte(OrderIngressCodec.TYPE_NEW_ORDER);
            out.writeLong(correlationId);
            out.writeLong(request.orderId());
            out.writeLong(request.userId());
            out.writeInt(request.symbolId());
            out.writeByte(request.side());
            out.writeByte(request.orderType());
            out.writeLong(request.price());
            out.writeLong(request.quantity());
            out.writeUTF(request.clientOrderId() == null ? "" : request.clientOrderId());
            out.writeLong(request.timestamp());
            if (request.amount() != 0L) {
                out.writeLong(request.amount());
            }
        }
        return bytes.toByteArray();
    }

    private static byte[] legacyCancel(long correlationId, long orderId, long userId, int symbolId)
            throws Exception {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        try (DataOutputStream out = new DataOutputStream(bytes)) {
            out.writeByte(OrderIngressCodec.TYPE_CANCEL);
            out.writeLong(correlationId);
            out.writeLong(orderId);
            out.writeLong(userId);
            out.writeInt(symbolId);
        }
        return bytes.toByteArray();
    }

    private static byte[] legacyFreezeAck(
            long orderId, long freezeId, long userId, int symbolId, byte result, int accountSlot)
            throws Exception {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        try (DataOutputStream out = new DataOutputStream(bytes)) {
            out.writeByte(OrderIngressCodec.TYPE_FREEZE_ACK);
            out.writeLong(orderId);
            out.writeLong(freezeId);
            out.writeLong(userId);
            out.writeInt(symbolId);
            out.writeByte(result);
            out.writeInt(accountSlot);
        }
        return bytes.toByteArray();
    }

    private static OrderRequest request(String clientOrderId, long amount) {
        return new OrderRequest(
                11L, 22L, 3, (byte) 1, (byte) 0, 100L, 5L, clientOrderId, 9L, amount);
    }

    @Test
    void newOrderEncodingMatchesLegacyBytesForAllModifiedUtfSerializations() throws Exception {
        String[] ids = {
                null, "", "c-123", "委托-αβγ", "😀-surrogate", "a\u0000b", "mix\u007f\u0080߿ࠀ"
        };
        for (String id : ids) {
            for (long amount : new long[] {0L, 5_250_000L}) {
                OrderRequest request = request(id, amount);
                byte[] expected = legacyNewOrder(77L, request);

                byte[] actual = OrderIngressCodec.encodeNewOrder(77L, request);
                assertThat(actual).as("clientOrderId=%s amount=%d", id, amount)
                        .isEqualTo(expected);
                assertThat(OrderIngressCodec.newOrderLength(request)).isEqualTo(expected.length);

                OrderIngressCodec.Message decoded = OrderIngressCodec.decode(actual);
                assertThat(decoded).isInstanceOf(OrderIngressCodec.NewOrder.class);
                assertThat(decoded).isEqualTo(new OrderIngressCodec.NewOrder(
                        77L, request(id == null ? "" : id, amount)));

                // 复用缓冲：更大 target 只写前 length 字节，尾部保持不变。
                byte[] target = new byte[expected.length + 13];
                Arrays.fill(target, (byte) 0x7F);
                int length = OrderIngressCodec.encodeNewOrderInto(77L, request, target);
                assertThat(length).isEqualTo(expected.length);
                assertThat(Arrays.copyOf(target, length)).isEqualTo(expected);
                assertThat(target[length]).isEqualTo((byte) 0x7F);
            }
        }
        assertThatThrownBy(() -> OrderIngressCodec.encodeNewOrderInto(
                1L, request("c-1", 0L), new byte[8]))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("too small");
    }

    @Test
    void newOrderOrderIdCanBeReadAndPatchedInPlaceAtFixedOffset() {
        OrderRequest request = new OrderRequest(
                0L, 22L, 3, (byte) 0, (byte) 0, 100L, 5L, "cid", 9L);
        byte[] payload = OrderIngressCodec.encodeNewOrder(77L, request);
        assertThat(OrderIngressCodec.NEW_ORDER_ORDER_ID_OFFSET).isEqualTo(9);
        assertThat(OrderIngressCodec.newOrderOrderId(payload)).isZero();

        OrderIngressCodec.writeNewOrderOrderId(payload, 1_234_567_890_123L);
        assertThat(OrderIngressCodec.newOrderOrderId(payload)).isEqualTo(1_234_567_890_123L);
        assertThat(OrderIngressCodec.type(payload)).isEqualTo(OrderIngressCodec.TYPE_NEW_ORDER);
        assertThat(OrderIngressCodec.symbolId(payload)).isEqualTo(3);
        OrderIngressCodec.NewOrder decoded =
                (OrderIngressCodec.NewOrder) OrderIngressCodec.decode(payload);
        assertThat(decoded.correlationId()).isEqualTo(77L);
        assertThat(decoded.request().orderId()).isEqualTo(1_234_567_890_123L);
        assertThat(decoded.request().clientOrderId()).isEqualTo("cid");
        assertThat(decoded.request().userId()).isEqualTo(22L);

        byte[] cancel = OrderIngressCodec.encodeCancel(7L, 42L, 101L, 2);
        assertThatThrownBy(() -> OrderIngressCodec.newOrderOrderId(cancel))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> OrderIngressCodec.writeNewOrderOrderId(cancel, 1L))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> OrderIngressCodec.writeNewOrderOrderId(payload, 0L))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> OrderIngressCodec.newOrderOrderId(new byte[8]))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void cancelAndFreezeAckEncodingMatchLegacyBytesAndReuseTargets() throws Exception {
        byte[] expectedCancel = legacyCancel(7L, 42L, 101L, 2);
        assertThat(OrderIngressCodec.encodeCancel(7L, 42L, 101L, 2)).isEqualTo(expectedCancel);
        byte[] cancelTarget = new byte[OrderIngressCodec.CANCEL_LENGTH + 5];
        Arrays.fill(cancelTarget, (byte) 0x55);
        assertThat(OrderIngressCodec.encodeCancelInto(7L, 42L, 101L, 2, cancelTarget))
                .isEqualTo(expectedCancel.length);
        assertThat(Arrays.copyOf(cancelTarget, expectedCancel.length)).isEqualTo(expectedCancel);
        assertThat(cancelTarget[expectedCancel.length]).isEqualTo((byte) 0x55);
        assertThat(OrderIngressCodec.decode(expectedCancel))
                .isEqualTo(new OrderIngressCodec.Cancel(7L, 42L, 101L, 2));

        byte[] expectedAck = legacyFreezeAck(42L, 9L, 101L, 2, (byte) 0, 1);
        assertThat(OrderIngressCodec.encodeFreezeAck(42L, 9L, 101L, 2, (byte) 0, 1))
                .isEqualTo(expectedAck);
        byte[] ackBuffer = new byte[OrderIngressCodec.FREEZE_ACK_LENGTH];
        assertThat(OrderIngressCodec.encodeFreezeAckInto(
                42L, 9L, 101L, 2, (byte) 0, 1, ackBuffer)).isEqualTo(expectedAck.length);
        assertThat(ackBuffer).isEqualTo(expectedAck);
        assertThat(OrderIngressCodec.decode(ackBuffer))
                .isEqualTo(new OrderIngressCodec.FreezeAck(42L, 9L, 101L, 2, (byte) 0, 1));

        assertThatThrownBy(() -> OrderIngressCodec.encodeCancelInto(
                1L, 2L, 3L, 4, new byte[OrderIngressCodec.CANCEL_LENGTH - 1]))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("too small");
        assertThatThrownBy(() -> OrderIngressCodec.encodeFreezeAckInto(
                1L, 2L, 3L, 4, (byte) 0, 1, new byte[OrderIngressCodec.FREEZE_ACK_LENGTH - 1]))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("too small");
    }
}
