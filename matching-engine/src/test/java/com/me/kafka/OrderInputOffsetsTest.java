package com.me.kafka;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

class OrderInputOffsetsTest {

    @Test
    void mergeTakesMaxPerTopicAndPartition() {
        OrderInputOffsets offsets = new OrderInputOffsets();
        offsets.merge("me.order.commands-batch", 0, 10L);
        offsets.merge("me.order.commands-batch", 0, 8L);
        offsets.merge("me.order.commands-batch", 1, 3L);
        offsets.merge("me.order.cancels-batch", 0, 99L);

        assertEquals(10L, offsets.lastOffset("me.order.commands-batch", 0));
        assertEquals(11L, offsets.nextOffset("me.order.commands-batch", 0));
        assertEquals(3L, offsets.lastOffset("me.order.commands-batch", 1));
        // 两个 topic 的 partition 0 必须分开。
        assertEquals(99L, offsets.lastOffset("me.order.cancels-batch", 0));
        assertEquals(-1L, offsets.nextOffset("me.order.commands-batch", 2));
    }

    @Test
    void jsonRoundTripKeepsAllTopicsAndPartitions() {
        OrderInputOffsets offsets = new OrderInputOffsets();
        offsets.merge("me.order.commands-batch", 0, 123L);
        offsets.merge("me.order.commands-batch", 7, 456L);
        offsets.merge("me.order.cancels-batch", 3, 789L);

        OrderInputOffsets decoded = OrderInputOffsets.fromJson(offsets.toJson());

        assertEquals(123L, decoded.lastOffset("me.order.commands-batch", 0));
        assertEquals(456L, decoded.lastOffset("me.order.commands-batch", 7));
        assertEquals(789L, decoded.lastOffset("me.order.cancels-batch", 3));
        assertEquals(-1L, decoded.lastOffset("me.order.cancels-batch", 0));
    }

    @Test
    void nullOrBlankJsonIsEmpty() {
        assertTrue(OrderInputOffsets.fromJson(null).isEmpty());
        assertTrue(OrderInputOffsets.fromJson("  ").isEmpty());
        assertEquals("{}", new OrderInputOffsets().toJson());
    }
}
