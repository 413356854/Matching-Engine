package com.exchange.order.matching;

import static org.assertj.core.api.Assertions.assertThat;

import com.exchange.common.market.Side;
import com.exchange.order.matching.engine.MatchingEngine;
import java.lang.management.ManagementFactory;
import org.junit.jupiter.api.Test;

/** Phase 1 baseline: hot-path allocation and throughput of the matching engine. */
class AllocationBaselineTest {

    private static final int WARMUP_ORDERS = 20_000;
    private static final int MEASURED_ORDERS = 60_000;
    private static final int CAPACITY = 120_000;

    @Test
    void hotPathAllocatesAlmostNothing() {
        MatchingEngine engine = new MatchingEngine(1, CAPACITY, CAPACITY, (a, b, c, d, e, f, g) -> { });

        long orderId = 0L;
        long basePrice = 1_000_000L;
        for (int i = 0; i < WARMUP_ORDERS; i++) {
            orderId++;
            engine.submitLimit(orderId, 1L, basePrice - orderId, 1L, Side.BUY.code());
        }

        com.sun.management.ThreadMXBean threadMx =
                (com.sun.management.ThreadMXBean) ManagementFactory.getThreadMXBean();
        long threadId = Thread.currentThread().threadId();
        long allocatedBefore = threadMx.getThreadAllocatedBytes(threadId);
        long startNanos = System.nanoTime();

        for (int i = 0; i < MEASURED_ORDERS; i++) {
            orderId++;
            engine.submitLimit(orderId, 1L, basePrice - orderId, 1L, Side.BUY.code());
        }

        long elapsedNanos = System.nanoTime() - startNanos;
        long allocatedAfter = threadMx.getThreadAllocatedBytes(threadId);
        double bytesPerOrder = (allocatedAfter - allocatedBefore) / (double) MEASURED_ORDERS;
        double ordersPerSecond = MEASURED_ORDERS / (elapsedNanos / 1_000_000_000.0);

        System.out.printf(
                "[perf] matching submit: %.0f orders/s, %.2f bytes/order, activeOrders=%d%n",
                ordersPerSecond, bytesPerOrder, engine.activeOrderCount());

        assertThat(engine.activeOrderCount()).isEqualTo(WARMUP_ORDERS + MEASURED_ORDERS);
        assertThat(bytesPerOrder).isLessThan(64.0);
        assertThat(ordersPerSecond).isGreaterThan(50_000.0);
    }
}