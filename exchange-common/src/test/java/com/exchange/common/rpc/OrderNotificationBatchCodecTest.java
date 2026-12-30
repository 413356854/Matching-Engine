package com.exchange.common.rpc;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.exchange.common.notify.OrderNotificationRecord;
import java.util.Arrays;
import java.util.List;
import org.junit.jupiter.api.Test;

class OrderNotificationBatchCodecTest {

    private static OrderNotificationRecord record(long orderId, byte status, byte reason) {
        return record(orderId, status, reason, "c-" + orderId);
    }

    private static OrderNotificationRecord record(
            long orderId, byte status, byte reason, String clientOrderId) {
        return new OrderNotificationRecord(
                orderId, 101L, 1, status, reason,
                10L, 4L, 400L,
                1_700_000_000_000_000L, 1_700_000_000_000_123L, 1_700_000_000_005_000L,
                clientOrderId);
    }

    @Test
    void roundTripsAllFieldsAndPreservesSlotAndRecords() {
        OrderNotificationRecord first = record(11L, (byte) 0, (byte) 0);
        OrderNotificationRecord second = record(12L, (byte) 4, (byte) 3, "");

        byte[] payload = OrderNotificationBatchCodec.encode(1, List.of(first, second));

        assertThat(OrderNotificationBatchCodec.isBatch(payload)).isTrue();
        OrderNotificationBatchCodec.Batch batch = OrderNotificationBatchCodec.decode(payload);
        assertThat(batch.slot()).isEqualTo(1);
        assertThat(batch.records()).containsExactly(first, second);
        assertThat(batch.records().get(0).clientOrderId()).isEqualTo("c-11");
        assertThat(batch.records().get(1).clientOrderId()).isEmpty();
    }

    @Test
    void encodesIntoReusableBufferWithMixedClientOrderIds() {
        OrderNotificationRecord first = record(21L, (byte) 0, (byte) 0, "client-21");
        OrderNotificationRecord second = record(22L, (byte) 2, (byte) 0, "");
        OrderNotificationRecord third = record(23L, (byte) 1, (byte) 0, "中文-client-23");
        OrderNotificationRecord[] records = {first, second, third};
        byte[] target = new byte[OrderNotificationBatchCodec.MAX_ENVELOPE_LENGTH];

        int length = OrderNotificationBatchCodec.encode(3, records, 0, 3, target);

        byte[] payload = Arrays.copyOf(target, length);
        OrderNotificationBatchCodec.Batch batch = OrderNotificationBatchCodec.decode(payload);
        assertThat(batch.slot()).isEqualTo(3);
        assertThat(batch.records()).containsExactly(first, second, third);
    }

    @Test
    void truncatesLongClientOrderIdAtUtf8Boundary() {
        OrderNotificationRecord ascii = record(31L, (byte) 0, (byte) 0, "a".repeat(300));
        OrderNotificationBatchCodec.Batch asciiBatch = OrderNotificationBatchCodec.decode(
                OrderNotificationBatchCodec.encode(0, List.of(ascii)));
        assertThat(asciiBatch.records().get(0).clientOrderId()).hasSize(256);

        // 每个中文字符 3 字节：256 字节最多放 85 个完整字符（255 字节），不截出半个字符。
        OrderNotificationRecord cjk = record(32L, (byte) 0, (byte) 0, "中".repeat(100));
        OrderNotificationBatchCodec.Batch cjkBatch = OrderNotificationBatchCodec.decode(
                OrderNotificationBatchCodec.encode(0, List.of(cjk)));
        assertThat(cjkBatch.records().get(0).clientOrderId()).isEqualTo("中".repeat(85));
    }

    @Test
    void rejectsEmptyOversizedAndCorruptedBatches() {
        assertThatThrownBy(() -> OrderNotificationBatchCodec.encode(0, List.of()))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> OrderNotificationBatchCodec.encode(
                0, java.util.Collections.nCopies(
                        OrderNotificationBatchCodec.MAX_RECORDS + 1,
                        record(1L, (byte) 0, (byte) 0))))
                .isInstanceOf(IllegalArgumentException.class);

        byte[] payload = OrderNotificationBatchCodec.encode(
                0, List.of(record(1L, (byte) 2, (byte) 0)));
        assertThat(OrderNotificationBatchCodec.isBatch(payload)).isTrue();
        byte[] extra = Arrays.copyOf(payload, payload.length + 1);
        assertThatThrownBy(() -> OrderNotificationBatchCodec.decode(extra))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> OrderNotificationBatchCodec.decode(
                Arrays.copyOf(payload, payload.length - 1)))
                .isInstanceOf(IllegalArgumentException.class);

        byte[] badMagic = payload.clone();
        badMagic[0] = 0;
        assertThat(OrderNotificationBatchCodec.isBatch(badMagic)).isFalse();
        assertThatThrownBy(() -> OrderNotificationBatchCodec.decode(badMagic))
                .isInstanceOf(IllegalArgumentException.class);

        // 单条 clientOrderId 长度超过上限必须拒绝，避免越界/超长解码。
        byte[] badClientLength = payload.clone();
        int lengthOffset = OrderNotificationBatchCodec.HEADER_LENGTH
                + OrderNotificationBatchCodec.FIXED_RECORD_LENGTH;
        BigEndianBytes.putShort(
                badClientLength, lengthOffset,
                (short) (OrderNotificationBatchCodec.MAX_CLIENT_ORDER_ID_BYTES + 1));
        assertThatThrownBy(() -> OrderNotificationBatchCodec.decode(badClientLength))
                .isInstanceOf(IllegalArgumentException.class);
    }
}
