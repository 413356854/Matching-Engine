package com.exchange.common.rpc;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;

class OrderSlotBatchCodecTest {

    @Test
    void encodePayloadsIntoMatchesEncodeAndHonorsTargetCapacity() {
        byte[] first = "new-order-0".getBytes(StandardCharsets.UTF_8);
        byte[] second = "new-order-1".getBytes(StandardCharsets.UTF_8);
        List<byte[]> payloads = List.of(first, second);
        byte[] expected = OrderSlotBatchCodec.encodePayloads(
                2, OrderSlotBatchCodec.Lane.INSERT, 10L, payloads);
        assertThat(OrderSlotBatchCodec.encodedPayloadsLength(
                2, OrderSlotBatchCodec.Lane.INSERT, 10L, payloads))
                .isEqualTo(expected.length);

        byte[] target = new byte[expected.length + 5];
        java.util.Arrays.fill(target, (byte) 0x7F);
        int length = OrderSlotBatchCodec.encodePayloadsInto(
                2, OrderSlotBatchCodec.Lane.INSERT, 10L, payloads, target);
        assertThat(length).isEqualTo(expected.length);
        assertThat(java.util.Arrays.copyOf(target, length)).isEqualTo(expected);
        assertThat(target[length]).isEqualTo((byte) 0x7F);

        assertThatThrownBy(() -> OrderSlotBatchCodec.encodePayloadsInto(
                2, OrderSlotBatchCodec.Lane.INSERT, 10L, payloads, new byte[4]))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("too small");
    }

    @Test
    void roundTripKeepsLaneBatchSequenceAndOrderedRecords() {
        byte[] first = "new-order-0".getBytes(StandardCharsets.UTF_8);
        byte[] second = "new-order-1".getBytes(StandardCharsets.UTF_8);
        byte[] encoded = OrderSlotBatchCodec.encode(
                2,
                OrderSlotBatchCodec.Lane.INSERT,
                10L,
                List.of(new OrderSlotBatchCodec.Record(first),
                        new OrderSlotBatchCodec.Record(second)));

        assertThat(OrderSlotBatchCodec.isBatch(encoded)).isTrue();
        OrderSlotBatchCodec.Batch batch = OrderSlotBatchCodec.decode(encoded);
        assertThat(batch.slot()).isEqualTo(2);
        assertThat(batch.lane()).isEqualTo(OrderSlotBatchCodec.Lane.INSERT);
        assertThat(batch.sequence()).isEqualTo(10L);
        assertThat(batch.recordCount()).isEqualTo(2);
        assertThat(batch.records())
                .extracting(OrderSlotBatchCodec.Record::payload)
                .containsExactly(first, second);
    }

    @Test
    void updateLaneHasItsOwnWireValueAndCanCarryMixedUpdatePayloads() {
        byte[] ack = "freeze-ack".getBytes(StandardCharsets.UTF_8);
        byte[] cancel = "cancel".getBytes(StandardCharsets.UTF_8);
        OrderSlotBatchCodec.Batch batch = OrderSlotBatchCodec.decode(
                OrderSlotBatchCodec.encode(
                        3, OrderSlotBatchCodec.Lane.UPDATE, 21L,
                        List.of(new OrderSlotBatchCodec.Record(ack),
                                new OrderSlotBatchCodec.Record(cancel))));
        assertThat(batch.slot()).isEqualTo(3);
        assertThat(batch.lane()).isEqualTo(OrderSlotBatchCodec.Lane.UPDATE);
        assertThat(batch.sequence()).isEqualTo(21L);
        assertThat(batch.records())
                .extracting(OrderSlotBatchCodec.Record::payload)
                .containsExactly(ack, cancel);
    }

    @Test
    void enforcesSingleListLimitAndRejectsEmptyBatch() {
        OrderSlotBatchCodec.Batch batch = OrderSlotBatchCodec.decode(
                OrderSlotBatchCodec.encode(
                        0, OrderSlotBatchCodec.Lane.UPDATE, 7L,
                        records(OrderSlotBatchCodec.MAX_RECORDS)));
        assertThat(batch.sequence()).isEqualTo(7L);
        assertThat(batch.records()).hasSize(OrderSlotBatchCodec.MAX_RECORDS);
        assertThat(batch.recordCount()).isEqualTo(OrderSlotBatchCodec.MAX_RECORDS);
        assertThat(OrderSlotBatchCodec.MAX_RECORDS).isEqualTo(1_000);

        assertThatThrownBy(() -> OrderSlotBatchCodec.encode(
                0, OrderSlotBatchCodec.Lane.INSERT, 1L,
                records(OrderSlotBatchCodec.MAX_RECORDS + 1)))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> OrderSlotBatchCodec.encode(
                0, OrderSlotBatchCodec.Lane.UPDATE, 1L, List.of()))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void decodeMessagesDecodesAllIngressMessagesInOnePass() {
        com.exchange.common.api.OrderRequest request = new com.exchange.common.api.OrderRequest(
                50_001L, 10_001L, 100, (byte) 1, (byte) 0,
                100_000L, 10L, "c-50_001", 123L);
        byte[] newOrder0 = OrderIngressCodec.encodeNewOrder(71L, request);
        byte[] newOrder1 = OrderIngressCodec.encodeNewOrder(
                72L, new com.exchange.common.api.OrderRequest(
                        50_002L, 10_002L, 100, (byte) 0, (byte) 0,
                        99_000L, 5L, "c-50_002", 124L));
        byte[] insertEncoded = OrderSlotBatchCodec.encode(
                2, OrderSlotBatchCodec.Lane.INSERT, 10L,
                List.of(new OrderSlotBatchCodec.Record(newOrder0),
                        new OrderSlotBatchCodec.Record(newOrder1)));
        OrderSlotBatchCodec.DecodedBatch insert =
                OrderSlotBatchCodec.decodeMessages(insertEncoded);
        assertThat(insert.slot()).isEqualTo(2);
        assertThat(insert.lane()).isEqualTo(OrderSlotBatchCodec.Lane.INSERT);
        assertThat(insert.recordCount()).isEqualTo(2);
        assertThat(insert.sequence()).isEqualTo(10L);
        assertThat(insert.messages()).containsExactly(
                new OrderIngressCodec.NewOrder(71L, request),
                new OrderIngressCodec.NewOrder(
                        72L, new com.exchange.common.api.OrderRequest(
                                50_002L, 10_002L, 100, (byte) 0, (byte) 0,
                                99_000L, 5L, "c-50_002", 124L)));

        byte[] cancel = OrderIngressCodec.encodeCancel(73L, 50_001L, 10_001L, 100);
        byte[] freezeAck = OrderIngressCodec.encodeFreezeAck(
                50_001L, 50_001L, 10_001L, 100, (byte) 0, 4);
        OrderSlotBatchCodec.DecodedBatch update = OrderSlotBatchCodec.decodeMessages(
                OrderSlotBatchCodec.encodePayloads(
                        3, OrderSlotBatchCodec.Lane.UPDATE, 21L,
                        List.of(cancel, freezeAck)));
        assertThat(update.slot()).isEqualTo(3);
        assertThat(update.lane()).isEqualTo(OrderSlotBatchCodec.Lane.UPDATE);
        assertThat(update.recordCount()).isEqualTo(2);
        assertThat(update.sequence()).isEqualTo(21L);
        assertThat(update.messages()).containsExactly(
                new OrderIngressCodec.Cancel(73L, 50_001L, 10_001L, 100),
                new OrderIngressCodec.FreezeAck(
                        50_001L, 50_001L, 10_001L, 100, (byte) 0, 4));

        byte[] malformedPayload = OrderSlotBatchCodec.encode(
                0, OrderSlotBatchCodec.Lane.UPDATE, 1L,
                List.of(new OrderSlotBatchCodec.Record(new byte[] {1, 2, 3})));
        assertThatThrownBy(() -> OrderSlotBatchCodec.decodeMessages(malformedPayload))
                .isInstanceOf(IllegalArgumentException.class);

        byte[] valid = OrderSlotBatchCodec.encode(
                0, OrderSlotBatchCodec.Lane.UPDATE, 1L,
                List.of(new OrderSlotBatchCodec.Record(freezeAck)));
        byte[] extended = new byte[valid.length + 1];
        System.arraycopy(valid, 0, extended, 0, valid.length);
        assertThatThrownBy(() -> OrderSlotBatchCodec.decodeMessages(extended))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("trailing");
        assertThatThrownBy(() -> OrderSlotBatchCodec.decodeMessages(new byte[3]))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void decodeMessagesForSlotDecodesClientOrderIdAndHonorsBufferSlice() {
        com.exchange.common.api.OrderRequest request = new com.exchange.common.api.OrderRequest(
                50_001L, 10_001L, 100, (byte) 1, (byte) 0,
                100_000L, 10L, "c-50_001", 123L);
        byte[] encoded = OrderSlotBatchCodec.encode(
                1, OrderSlotBatchCodec.Lane.INSERT, 7L,
                List.of(new OrderSlotBatchCodec.Record(
                        OrderIngressCodec.encodeNewOrder(71L, request))));
        byte[] padded = new byte[encoded.length + 9];
        java.util.Arrays.fill(padded, (byte) 0x5A);
        System.arraycopy(encoded, 0, padded, 4, encoded.length);

        OrderSlotBatchCodec.DecodedBatch fast =
                OrderSlotBatchCodec.decodeMessagesForSlot(padded, 4, encoded.length);
        assertThat(fast.slot()).isEqualTo(1);
        assertThat(fast.lane()).isEqualTo(OrderSlotBatchCodec.Lane.INSERT);
        assertThat(fast.sequence()).isEqualTo(7L);
        assertThat(fast.recordCount()).isEqualTo(1);
        OrderIngressCodec.NewOrder newOrder =
                (OrderIngressCodec.NewOrder) fast.messages().get(0);
        assertThat(newOrder.correlationId()).isEqualTo(71L);
        assertThat(newOrder.request().clientOrderId()).isEqualTo("c-50_001");
        assertThat(newOrder.request().orderId()).isEqualTo(50_001L);
        assertThat(newOrder.request().userId()).isEqualTo(10_001L);
        assertThat(newOrder.request().symbolId()).isEqualTo(100);
        assertThat(newOrder.request().side()).isEqualTo((byte) 1);
        assertThat(newOrder.request().orderType()).isEqualTo((byte) 0);
        assertThat(newOrder.request().price()).isEqualTo(100_000L);
        assertThat(newOrder.request().quantity()).isEqualTo(10L);
        assertThat(newOrder.request().timestamp()).isEqualTo(123L);
        assertThat(newOrder.request().amount()).isEqualTo(0L);

        OrderIngressCodec.NewOrder full = (OrderIngressCodec.NewOrder)
                OrderSlotBatchCodec.decodeMessages(encoded).messages().get(0);
        assertThat(full.request().clientOrderId()).isEqualTo("c-50_001");

        assertThatThrownBy(() -> OrderSlotBatchCodec.decodeMessagesForSlot(
                padded, 4, encoded.length - 1))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> OrderSlotBatchCodec.decodeMessagesForSlot(
                padded, 5, encoded.length))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> OrderSlotBatchCodec.decodeMessagesForSlot(
                padded, 4, encoded.length + 1))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("trailing");
        assertThatThrownBy(() -> OrderSlotBatchCodec.decodeMessagesForSlot(
                padded, -1, encoded.length))
                .isInstanceOf(IllegalArgumentException.class);

        // clientOrderId 物化仍保留 modified-UTF8 合法性校验
        byte[] payload = OrderIngressCodec.encodeNewOrder(71L, request);
        int utfStart = payload.length - Long.BYTES - "c-50_001".length();
        payload[utfStart] = (byte) 0xFF;
        byte[] malformed = OrderSlotBatchCodec.encode(
                1, OrderSlotBatchCodec.Lane.INSERT, 7L,
                List.of(new OrderSlotBatchCodec.Record(payload)));
        assertThatThrownBy(() -> OrderSlotBatchCodec.decodeMessagesForSlot(
                malformed, 0, malformed.length))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("malformed");
    }

    @Test
    void rejectsLegacyPerRecordSequenceVersionWrongLaneTruncationAndTrailingBytes() {
        byte[] valid = OrderSlotBatchCodec.encode(
                1, OrderSlotBatchCodec.Lane.INSERT, 1L,
                List.of(new OrderSlotBatchCodec.Record(new byte[] {1})));
        byte[] oldPerRecordVersion = valid.clone();
        ByteBuffer.wrap(oldPerRecordVersion).putShort(4, (short) 2);
        assertThatThrownBy(() -> OrderSlotBatchCodec.decode(oldPerRecordVersion))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("version");

        byte[] badLane = valid.clone();
        badLane[4 + 2 + 4] = 3;
        assertThatThrownBy(() -> OrderSlotBatchCodec.decode(badLane))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("lane");

        byte[] truncated = new byte[valid.length - 1];
        System.arraycopy(valid, 0, truncated, 0, truncated.length);
        assertThatThrownBy(() -> OrderSlotBatchCodec.decode(truncated))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> OrderSlotBatchCodec.decode(new byte[3]))
                .isInstanceOf(IllegalArgumentException.class);
        byte[] extended = new byte[valid.length + 1];
        System.arraycopy(valid, 0, extended, 0, valid.length);
        assertThatThrownBy(() -> OrderSlotBatchCodec.decode(extended))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("trailing");

        byte[] wrongMagic = valid.clone();
        wrongMagic[0] ^= 0x01;
        assertThat(OrderSlotBatchCodec.isBatch(wrongMagic)).isFalse();
        assertThatThrownBy(() -> OrderSlotBatchCodec.decode(wrongMagic))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void encodePayloadsMatchesRecordBasedEncodeWithSingleBatchSequence() {
        byte[] first = "new-order-0".getBytes(StandardCharsets.UTF_8);
        byte[] second = "new-order-1".getBytes(StandardCharsets.UTF_8);
        byte[] insertExpected = OrderSlotBatchCodec.encode(
                2, OrderSlotBatchCodec.Lane.INSERT, 10L,
                List.of(new OrderSlotBatchCodec.Record(first),
                        new OrderSlotBatchCodec.Record(second)));
        byte[] insertActual = OrderSlotBatchCodec.encodePayloads(
                2, OrderSlotBatchCodec.Lane.INSERT, 10L, List.of(first, second));
        assertThat(insertActual).isEqualTo(insertExpected);

        byte[] ack = "freeze-ack".getBytes(StandardCharsets.UTF_8);
        byte[] cancel = "cancel".getBytes(StandardCharsets.UTF_8);
        byte[] updateExpected = OrderSlotBatchCodec.encode(
                3, OrderSlotBatchCodec.Lane.UPDATE, 21L,
                List.of(new OrderSlotBatchCodec.Record(ack),
                        new OrderSlotBatchCodec.Record(cancel)));
        byte[] updateActual = OrderSlotBatchCodec.encodePayloads(
                3, OrderSlotBatchCodec.Lane.UPDATE, 21L, List.of(ack, cancel));
        assertThat(updateActual).isEqualTo(updateExpected);

        assertThatThrownBy(() -> OrderSlotBatchCodec.encodePayloads(
                -1, OrderSlotBatchCodec.Lane.INSERT, 1L, List.of(first)))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> OrderSlotBatchCodec.encodePayloads(
                0, null, 1L, List.of(first)))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> OrderSlotBatchCodec.encodePayloads(
                0, OrderSlotBatchCodec.Lane.INSERT, 1L, null))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> OrderSlotBatchCodec.encodePayloads(
                0, OrderSlotBatchCodec.Lane.INSERT, 1L, List.of()))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> OrderSlotBatchCodec.encodePayloads(
                0, OrderSlotBatchCodec.Lane.INSERT, -1L, List.of(first)))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> OrderSlotBatchCodec.encodePayloads(
                0, OrderSlotBatchCodec.Lane.INSERT, 1L,
                java.util.Arrays.asList(first, null)))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> OrderSlotBatchCodec.encodePayloads(
                0, OrderSlotBatchCodec.Lane.INSERT, 1L,
                java.util.Collections.nCopies(
                        OrderSlotBatchCodec.MAX_RECORDS + 1, first)))
                .isInstanceOf(IllegalArgumentException.class);
    }

    private static List<OrderSlotBatchCodec.Record> records(int count) {
        List<OrderSlotBatchCodec.Record> records = new ArrayList<>(count);
        for (int i = 0; i < count; i++) {
            records.add(new OrderSlotBatchCodec.Record(new byte[] {(byte) i}));
        }
        return records;
    }
}
