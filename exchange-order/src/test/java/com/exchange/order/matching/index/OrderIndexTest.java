package com.exchange.order.matching.index;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import org.junit.jupiter.api.Test;

class OrderIndexTest {

    @Test
    void putGetRemove() {
        OrderIndex index = new OrderIndex(4);
        assertThat(index.put(101L, 0)).isTrue();
        assertThat(index.put(202L, 1)).isTrue();
        assertThat(index.get(101L)).isEqualTo(0);
        assertThat(index.get(202L)).isEqualTo(1);
        assertThat(index.get(303L)).isEqualTo(-1);
        assertThat(index.put(101L, 5)).isFalse();
        assertThat(index.get(101L)).isEqualTo(5);

        assertThat(index.remove(101L)).isTrue();
        assertThat(index.remove(101L)).isFalse();
        assertThat(index.get(101L)).isEqualTo(-1);
        assertThat(index.size()).isEqualTo(1);

        assertThat(index.put(101L, 9)).isTrue();
        assertThat(index.get(101L)).isEqualTo(9);
    }

    @Test
    void resizesUnderLoadAndKeepsEntries() {
        OrderIndex index = new OrderIndex(8);
        int initialCapacity = index.capacity();
        for (long id = 1; id <= 2_000; id++) {
            assertThat(index.put(id, (int) id)).isTrue();
        }
        assertThat(index.capacity()).isGreaterThan(initialCapacity);
        assertThat(index.size()).isEqualTo(2_000);
        for (long id = 1; id <= 2_000; id++) {
            assertThat(index.get(id)).isEqualTo((int) id);
        }
        for (long id = 1; id <= 1_000; id++) {
            assertThat(index.remove(id)).isTrue();
        }
        assertThat(index.size()).isEqualTo(1_000);
        for (long id = 1_001; id <= 2_000; id++) {
            assertThat(index.get(id)).isEqualTo((int) id);
        }
    }

    @Test
    void rejectsInvalidKeys() {
        OrderIndex index = new OrderIndex(4);
        assertThatThrownBy(() -> index.put(0L, 0)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> index.put(-1L, 0)).isInstanceOf(IllegalArgumentException.class);
        assertThat(index.get(0L)).isEqualTo(-1);
        assertThat(index.get(-5L)).isEqualTo(-1);
    }
}