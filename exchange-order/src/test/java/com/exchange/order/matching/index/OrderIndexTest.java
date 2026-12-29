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
    void putIfAbsentKeepsExistingSlotAndValidatesInputs() {
        OrderIndex index = new OrderIndex(4);
        assertThat(index.putIfAbsent(101L, 3)).isTrue();
        assertThat(index.putIfAbsent(101L, 9)).isFalse();
        assertThat(index.get(101L)).isEqualTo(3);
        assertThat(index.size()).isEqualTo(1);

        for (long id = 1L; id <= 1_000L; id++) {
            assertThat(index.putIfAbsent(id + 1_000L, (int) id)).isTrue();
        }
        assertThat(index.capacity()).isGreaterThan(4);
        assertThat(index.size()).isEqualTo(1_001);
        assertThat(index.get(101L)).isEqualTo(3);
        assertThat(index.get(1_101L)).isEqualTo(101);
        assertThat(index.get(2_000L)).isEqualTo(1_000);
        assertThat(index.putIfAbsent(2_000L, 7)).isFalse();
        assertThat(index.get(2_000L)).isEqualTo(1_000);

        assertThatThrownBy(() -> index.putIfAbsent(0L, 0))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> index.putIfAbsent(-1L, 0))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> index.putIfAbsent(1L, -1))
                .isInstanceOf(IllegalArgumentException.class);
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

    @Test
    void backwardShiftDeleteMatchesHashMapAndDoesNotAccumulateTombstones() {
        OrderIndex index = new OrderIndex(32);
        java.util.Map<Long, Integer> expected = new java.util.HashMap<>();
        java.util.Random random = new java.util.Random(42L);
        for (int i = 0; i < 50_000; i++) {
            long key = 1L + random.nextInt(2_000);
            int op = random.nextInt(10);
            if (op < 4) {
                int slot = random.nextInt(1_000);
                boolean inserted = index.put(key, slot);
                boolean wasNew = !expected.containsKey(key);
                assertThat(inserted).isEqualTo(wasNew);
                expected.put(key, slot);
            } else if (op < 7) {
                boolean removed = index.remove(key);
                assertThat(removed).isEqualTo(expected.remove(key) != null);
            } else {
                assertThat(index.get(key)).isEqualTo(expected.getOrDefault(key, -1));
                assertThat(index.contains(key)).isEqualTo(expected.containsKey(key));
            }
            assertThat(index.size()).isEqualTo(expected.size());
        }
        // 活跃 key 最多 2000；无墓碑累积时容量只按活跃量扩容，不会随 5 万次增删持续翻倍。
        assertThat(index.capacity()).isLessThanOrEqualTo(8_192);
        for (java.util.Map.Entry<Long, Integer> entry : expected.entrySet()) {
            assertThat(index.get(entry.getKey())).isEqualTo(entry.getValue());
        }
    }
}