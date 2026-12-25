package com.exchange.wal;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.lmax.disruptor.AlertException;
import com.lmax.disruptor.TimeoutException;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;

class WalSlotRingTest {

    @Test
    void publishesBatchAsSingleRingEventAndClearsPayloadAfterAdvance() {
        try (WalSlotRing ring = new WalSlotRing(
                "test-ring-batch-" + System.nanoTime(), 8)) {
            List<byte[]> batch = List.of(new byte[] {1, 2}, new byte[] {3});
            assertThat(ring.tryPublishBatch(10L, batch)).isTrue();
            assertThat(ring.recordCountAt(0L)).isEqualTo(2);
            assertThat(ring.walSequenceAt(0L)).isEqualTo(10L);
            assertThat(ring.payloadsAt(0L)).isSameAs(batch);
            assertThat(ring.size()).isEqualTo(1L);

            ring.advance(0L);
            assertThat(ring.payloadsAt(0L)).isNull();
            assertThat(ring.recordCountAt(0L)).isZero();
            assertThat(ring.size()).isZero();
        }
    }

    @Test
    void preservesOrderAcrossCapacityBoundary() {
        try (WalSlotRing ring = new WalSlotRing("test-ring-order-" + System.nanoTime(), 8)) {
            for (int i = 0; i < 8; i++) {
                assertThat(ring.tryPublish(i + 1L, new byte[] {(byte) i})).isTrue();
            }
            for (long sequence = 0L; sequence < 8L; sequence++) {
                assertThat(ring.payloadAt(sequence)[0]).isEqualTo((byte) sequence);
                assertThat(ring.walSequenceAt(sequence)).isEqualTo(sequence + 1L);
            }
            ring.advance(7L);

            for (int i = 8; i < 16; i++) {
                assertThat(ring.tryPublish(i + 1L, new byte[] {(byte) i})).isTrue();
            }
            for (long sequence = 8L; sequence < 16L; sequence++) {
                assertThat(ring.payloadAt(sequence)[0]).isEqualTo((byte) sequence);
                assertThat(ring.walSequenceAt(sequence)).isEqualTo(sequence + 1L);
            }
            ring.advance(15L);
            assertThat(ring.size()).isZero();
        }
    }

    @Test
    void fullRingRejectsPublishUntilConsumerAdvances() {
        try (WalSlotRing ring = new WalSlotRing("test-ring-full-" + System.nanoTime(), 16)) {
            for (int i = 0; i < 16; i++) {
                assertThat(ring.tryPublish(i + 1L, new byte[] {(byte) i})).isTrue();
            }
            assertThat(ring.size()).isEqualTo(16L);
            assertThat(ring.tryPublish(17L, "overflow".getBytes(StandardCharsets.UTF_8)))
                    .isFalse();

            ring.advance(0L);
            assertThat(ring.tryPublish(
                    17L, "after-advance".getBytes(StandardCharsets.UTF_8))).isTrue();
            assertThat(ring.size()).isEqualTo(16L);
        }
    }

    @Test
    void rejectsNonPowerOfTwoCapacity() {
        assertThatThrownBy(() -> new WalSlotRing("test-ring-invalid", 10_240))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("power of 2");
    }

    @Test
    void awaitAvailableTimesOutWhenRingIsEmpty() {
        try (WalSlotRing ring = new WalSlotRing("test-ring-timeout-" + System.nanoTime(), 8)) {
            assertThatThrownBy(() ->
                    ring.awaitAvailable(0L, TimeUnit.MILLISECONDS.toNanos(10L)))
                    .isInstanceOf(TimeoutException.class);
        }
    }

    @Test
    void publishWakesAwaitingConsumerThroughRingBarrier() throws Exception {
        try (WalSlotRing ring = new WalSlotRing("test-ring-wake-" + System.nanoTime(), 8)) {
            AtomicReference<Throwable> failure = new AtomicReference<>();
            AtomicLong available = new AtomicLong(Long.MIN_VALUE);
            Thread waiter = new Thread(() -> {
                try {
                    available.set(ring.awaitAvailable(0L, Long.MAX_VALUE));
                } catch (Throwable e) {
                    failure.set(e);
                }
            }, "test-ring-waiter");
            waiter.setDaemon(true);
            waiter.start();
            try {
                awaitThreadState(waiter, Thread.State.WAITING);
                assertThat(ring.tryPublish(1L, new byte[] {1})).isTrue();
                waiter.join(2_000L);
            } finally {
                if (waiter.isAlive()) {
                    ring.wakeConsumer();
                    waiter.join(2_000L);
                }
            }
            assertThat(waiter.isAlive()).isFalse();
            assertThat(failure.get()).isNull();
            assertThat(available.get()).isZero();
        }
    }

    @Test
    void alertWakesAwaitingConsumer() throws Exception {
        try (WalSlotRing ring = new WalSlotRing("test-ring-alert-" + System.nanoTime(), 8)) {
            AtomicReference<Throwable> failure = new AtomicReference<>();
            Thread waiter = new Thread(() -> {
                try {
                    ring.awaitAvailable(0L, Long.MAX_VALUE);
                } catch (Throwable e) {
                    failure.set(e);
                }
            }, "test-ring-alert-waiter");
            waiter.setDaemon(true);
            waiter.start();
            try {
                awaitThreadState(waiter, Thread.State.WAITING);
                ring.wakeConsumer();
                waiter.join(2_000L);
            } finally {
                if (waiter.isAlive()) {
                    ring.wakeConsumer();
                }
            }
            assertThat(waiter.isAlive()).isFalse();
            assertThat(failure.get()).isInstanceOf(AlertException.class);
        }
    }

    @Test
    void advanceWakesProducerWaitingForSpace() throws Exception {
        try (WalSlotRing ring = new WalSlotRing("test-ring-space-" + System.nanoTime(), 8)) {
            for (int i = 0; i < 8; i++) {
                assertThat(ring.tryPublish(i + 1L, new byte[] {(byte) i})).isTrue();
            }
            AtomicReference<Throwable> failure = new AtomicReference<>();
            Thread waiter = new Thread(() -> {
                try {
                    ring.awaitSpace(TimeUnit.SECONDS.toNanos(2L));
                } catch (Throwable e) {
                    failure.set(e);
                }
            }, "test-ring-space-waiter");
            waiter.setDaemon(true);
            waiter.start();
            try {
                awaitThreadState(waiter, Thread.State.TIMED_WAITING);
                ring.advance(0L);
                waiter.join(2_000L);
            } finally {
                if (waiter.isAlive()) {
                    ring.close();
                }
            }
            assertThat(waiter.isAlive()).isFalse();
            assertThat(failure.get()).isNull();
            assertThat(ring.tryPublish(9L, new byte[] {9})).isTrue();
        }
    }

    private static void awaitThreadState(Thread thread, Thread.State state)
            throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(2L);
        while (thread.getState() != state && System.nanoTime() < deadline) {
            Thread.sleep(1L);
        }
    }
}
