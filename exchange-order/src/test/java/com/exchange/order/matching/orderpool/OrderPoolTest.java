package com.exchange.order.matching.orderpool;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import org.junit.jupiter.api.Test;

class OrderPoolTest {

    @Test
    void acquireAndReleaseReuseSlotsWithoutAllocation() {
        OrderPool pool = new OrderPool(4);
        assertThat(pool.capacity()).isEqualTo(4);

        Order first = pool.acquire();
        Order second = pool.acquire();
        assertThat(first).isNotSameAs(second);
        assertThat(pool.inUse()).isEqualTo(2);
        assertThat(pool.available()).isEqualTo(2);

        int firstSlot = first.slot;
        pool.release(first.slot);
        assertThat(pool.inUse()).isEqualTo(1);
        Order reused = pool.acquire();
        assertThat(reused.slot).isEqualTo(firstSlot);
    }

    @Test
    void exhaustedPoolReturnsNull() {
        OrderPool pool = new OrderPool(2);
        assertThat(pool.acquire()).isNotNull();
        assertThat(pool.acquire()).isNotNull();
        assertThat(pool.acquire()).isNull();
    }

    @Test
    void releaseUnknownOrDoubleReleaseFails() {
        OrderPool pool = new OrderPool(1);
        Order order = pool.acquire();
        pool.release(order.slot);
        assertThatThrownBy(() -> pool.release(order.slot)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> pool.release(99)).isInstanceOf(IllegalArgumentException.class);
    }
}