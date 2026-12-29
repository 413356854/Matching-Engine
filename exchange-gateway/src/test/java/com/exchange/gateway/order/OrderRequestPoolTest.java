package com.exchange.gateway.order;

import static org.assertj.core.api.Assertions.assertThat;

import com.exchange.common.api.OrderRequest;
import org.junit.jupiter.api.Test;

class OrderRequestPoolTest {

    @Test
    void reusesReleasedRequestsAndFallsBackWhenEmpty() {
        OrderRequestPool pool = new OrderRequestPool(2);
        OrderRequest first = pool.pollOrNew();
        OrderRequest second = pool.pollOrNew();
        assertThat(first).isNotSameAs(second);

        // 池空时回退新建实例，不阻塞
        OrderRequest extra = pool.pollOrNew();
        assertThat(extra).isNotNull().isNotSameAs(first).isNotSameAs(second);

        // 容量 2：归还前两个成功，第三个池满丢弃
        assertThat(pool.offerIfRoom(first)).isTrue();
        assertThat(pool.offerIfRoom(second)).isTrue();
        assertThat(pool.offerIfRoom(extra)).isFalse();
        // FIFO 复用原实例
        assertThat(pool.pollOrNew()).isSameAs(first);
        assertThat(pool.pollOrNew()).isSameAs(second);
        assertThat(pool.pollOrNew()).isNotNull().isNotSameAs(first).isNotSameAs(second);
    }

    @Test
    void mutableRequestSupportsFullSetAndSetOrderId() {
        OrderRequest request = OrderRequestPool.acquire();
        request.set(0L, 101L, 2, (byte) 1, (byte) 0, 100L, 5L, "c-1", 123L, 999L);
        request.setOrderId(42L);
        assertThat(request.orderId()).isEqualTo(42L);
        assertThat(request.userId()).isEqualTo(101L);
        assertThat(request.symbolId()).isEqualTo(2);
        assertThat(request.side()).isEqualTo((byte) 1);
        assertThat(request.orderType()).isZero();
        assertThat(request.price()).isEqualTo(100L);
        assertThat(request.quantity()).isEqualTo(5L);
        assertThat(request.clientOrderId()).isEqualTo("c-1");
        assertThat(request.timestamp()).isEqualTo(123L);
        assertThat(request.amount()).isEqualTo(999L);
        assertThat(request).isEqualTo(new OrderRequest(
                42L, 101L, 2, (byte) 1, (byte) 0, 100L, 5L, "c-1", 123L, 999L));
        assertThat(request.hashCode()).isEqualTo(new OrderRequest(
                42L, 101L, 2, (byte) 1, (byte) 0, 100L, 5L, "c-1", 123L, 999L).hashCode());
        assertThat(request.toString()).startsWith("OrderRequest[orderId=42");

        // 9 参 set 默认 amount = 0
        request.set(7L, 102L, 1, (byte) 0, (byte) 0, 99L, 3L, "c-2", 456L);
        assertThat(request.amount()).isZero();
        assertThat(request.orderId()).isEqualTo(7L);
        OrderRequestPool.release(request);
    }
}
