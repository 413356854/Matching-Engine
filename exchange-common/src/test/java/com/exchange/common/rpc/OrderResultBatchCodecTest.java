package com.exchange.common.rpc;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.exchange.common.api.OrderResult;
import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.List;
import org.junit.jupiter.api.Test;

class OrderResultBatchCodecTest {

    private static final OrderResult ACCEPTED = new OrderResult(
            true, (byte) 0, 11L, 101L, 1, (byte) 0, 100L, 5L, 0L, 5L,
            (byte) 0, List.of());
    private static final OrderResult REJECTED =
            OrderResult.rejected(12L, 202L, 2, (byte) 3);
    private static final byte[] ACCEPTED_FRAME = OrderRpcCodec.encodeResultFrame(9001L, ACCEPTED);
    private static final byte[] REJECTED_FRAME = OrderRpcCodec.encodeResultFrame(9002L, REJECTED);

    @Test
    void roundTripsFramesInTheirOriginalOrderAndEncoding() {
        byte[] encoded = OrderResultBatchCodec.encode(
                List.of(ACCEPTED_FRAME, REJECTED_FRAME, ACCEPTED_FRAME));

        assertThat(OrderResultBatchCodec.isBatch(encoded)).isTrue();
        List<byte[]> decoded = OrderResultBatchCodec.decode(encoded);
        assertThat(decoded).hasSize(3);
        for (int i = 0; i < decoded.size(); i++) {
            assertThat(decoded.get(i)).isEqualTo(
                    i == 1 ? REJECTED_FRAME : ACCEPTED_FRAME);
        }
        OrderRpcCodec.CorrelatedResult first =
                OrderRpcCodec.decodeResultFrame(decoded.get(0));
        assertThat(first.correlationId()).isEqualTo(9001L);
        assertThat(first.result()).isEqualTo(ACCEPTED);
        OrderRpcCodec.CorrelatedResult second =
                OrderRpcCodec.decodeResultFrame(decoded.get(1));
        assertThat(second.correlationId()).isEqualTo(9002L);
        assertThat(second.result()).isEqualTo(REJECTED);
    }

    @Test
    void encodeResultsMatchesPerFrameEncodingByteForByte() {
        com.exchange.common.api.TradeFill fill = new com.exchange.common.api.TradeFill(
                501L, 3, 99L, 4L, 41L, 42L, (byte) 1);
        OrderResult filled = new OrderResult(
                true, (byte) 0, 41L, 301L, 3, (byte) 0, 99L, 10L, 4L, 6L,
                (byte) 1, List.of(fill, fill));
        List<OrderRpcCodec.CorrelatedResult> records = List.of(
                new OrderRpcCodec.CorrelatedResult(9101L, ACCEPTED),
                new OrderRpcCodec.CorrelatedResult(9102L, REJECTED),
                new OrderRpcCodec.CorrelatedResult(9103L, filled));

        byte[] expected = OrderResultBatchCodec.encode(List.of(
                OrderRpcCodec.encodeResultFrame(9101L, ACCEPTED),
                OrderRpcCodec.encodeResultFrame(9102L, REJECTED),
                OrderRpcCodec.encodeResultFrame(9103L, filled)));
        byte[] actual = OrderResultBatchCodec.encodeResults(records);

        assertThat(actual).isEqualTo(expected);
        List<byte[]> frames = OrderResultBatchCodec.decode(actual);
        assertThat(frames).hasSize(3);
        assertThat(OrderRpcCodec.decodeResultFrame(frames.get(2)))
                .isEqualTo(new OrderRpcCodec.CorrelatedResult(9103L, filled));
    }

    @Test
    void encodeResultsIntoReusesTargetBufferAndSupportsSubrange() {
        com.exchange.common.api.TradeFill fill = new com.exchange.common.api.TradeFill(
                501L, 3, 99L, 4L, 41L, 42L, (byte) 1);
        OrderResult filled = new OrderResult(
                true, (byte) 0, 41L, 301L, 3, (byte) 0, 99L, 10L, 4L, 6L,
                (byte) 1, List.of(fill, fill));
        List<OrderRpcCodec.CorrelatedResult> records = List.of(
                new OrderRpcCodec.CorrelatedResult(9101L, ACCEPTED),
                new OrderRpcCodec.CorrelatedResult(9102L, REJECTED),
                new OrderRpcCodec.CorrelatedResult(9103L, filled));

        byte[] expected = OrderResultBatchCodec.encodeResults(records.subList(1, 3));
        int needed = OrderResultBatchCodec.encodedResultsLength(records, 1, 3);
        assertThat(needed).isEqualTo(expected.length);
        byte[] buffer = new byte[needed + 8];
        Arrays.fill(buffer, (byte) 0x5A);

        int length = OrderResultBatchCodec.encodeResultsInto(records, 1, 3, buffer);

        assertThat(length).isEqualTo(expected.length);
        assertThat(Arrays.copyOf(buffer, length)).isEqualTo(expected);
        assertThat(buffer[length]).isEqualTo((byte) 0x5A);
        List<byte[]> frames = OrderResultBatchCodec.decode(Arrays.copyOf(buffer, length));
        assertThat(frames).hasSize(2);
        assertThat(OrderRpcCodec.decodeResultFrame(frames.get(0)))
                .isEqualTo(new OrderRpcCodec.CorrelatedResult(9102L, REJECTED));
        assertThat(OrderRpcCodec.decodeResultFrame(frames.get(1)))
                .isEqualTo(new OrderRpcCodec.CorrelatedResult(9103L, filled));

        assertThatThrownBy(() -> OrderResultBatchCodec.encodeResultsInto(
                records, 1, 3, new byte[length - 1]))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("too small");
        assertThatThrownBy(() -> OrderResultBatchCodec.encodeResultsInto(
                records, 1, 3, null))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("too small");
        assertThatThrownBy(() -> OrderResultBatchCodec.encodeResultsInto(
                records, -1, 2, buffer))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> OrderResultBatchCodec.encodeResultsInto(
                records, 2, 1, buffer))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> OrderResultBatchCodec.encodeResultsInto(
                records, 0, 4, buffer))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> OrderResultBatchCodec.encodeResultsInto(
                null, 0, 1, buffer))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void encodeResultsRejectsEmptyAndInvalidRecords() {
        assertThatThrownBy(() -> OrderResultBatchCodec.encodeResults(List.of()))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> OrderResultBatchCodec.encodeResults(null))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> OrderResultBatchCodec.encodeResults(
                Arrays.asList(new OrderRpcCodec.CorrelatedResult(1L, ACCEPTED), null)))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> OrderResultBatchCodec.encodeResults(
                List.of(new OrderRpcCodec.CorrelatedResult(1L, null))))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void rawResultFrameIsNotMisclassifiedAsBatch() {
        assertThat(OrderResultBatchCodec.isBatch(ACCEPTED_FRAME)).isFalse();
        assertThat(OrderResultBatchCodec.isBatch(null)).isFalse();
        assertThat(OrderResultBatchCodec.isBatch(new byte[0])).isFalse();
    }

    @Test
    void rejectsEmptyAndInvalidBatches() {
        assertThatThrownBy(() -> OrderResultBatchCodec.encode(List.of()))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> OrderResultBatchCodec.encode(null))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> OrderResultBatchCodec.encode(
                Arrays.asList(ACCEPTED_FRAME, null)))
                .isInstanceOf(IllegalArgumentException.class);

        byte[] encoded = OrderResultBatchCodec.encode(
                List.of(ACCEPTED_FRAME, REJECTED_FRAME));
        assertThatThrownBy(() -> OrderResultBatchCodec.decode(
                Arrays.copyOf(encoded, encoded.length - 1)))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> OrderResultBatchCodec.decode(Arrays.copyOf(encoded, 5)))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> OrderResultBatchCodec.decode(
                Arrays.copyOf(encoded, encoded.length + 1)))
                .isInstanceOf(IllegalArgumentException.class);

        byte[] wrongVersion = Arrays.copyOf(encoded, encoded.length);
        ByteBuffer.wrap(wrongVersion).position(4).putShort((short) 2);
        assertThat(OrderResultBatchCodec.isBatch(wrongVersion)).isTrue();
        assertThatThrownBy(() -> OrderResultBatchCodec.decode(wrongVersion))
                .isInstanceOf(IllegalArgumentException.class);

        byte[] zeroCount = Arrays.copyOf(encoded, OrderResultBatchCodec.HEADER_LENGTH);
        ByteBuffer.wrap(zeroCount).position(6).putInt(0);
        assertThatThrownBy(() -> OrderResultBatchCodec.decode(zeroCount))
                .isInstanceOf(IllegalArgumentException.class);
    }
}
