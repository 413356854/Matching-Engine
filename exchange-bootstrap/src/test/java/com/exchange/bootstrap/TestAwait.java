package com.exchange.bootstrap;

import java.util.function.BooleanSupplier;

/** 异步管线测试的小工具：轮询等待某个条件成立（结算/回执是异步的）。 */
final class TestAwait {

    private TestAwait() {
    }

    static void until(BooleanSupplier condition, long timeoutMillis, String description) {
        long deadline = System.nanoTime() + timeoutMillis * 1_000_000L;
        while (System.nanoTime() < deadline) {
            if (condition.getAsBoolean()) {
                return;
            }
            sleep(2L);
        }
        throw new AssertionError("timeout waiting for " + description);
    }

    static void sleep(long millis) {
        try {
            Thread.sleep(millis);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("interrupted", e);
        }
    }
}
