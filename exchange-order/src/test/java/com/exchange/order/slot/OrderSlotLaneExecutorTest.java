package com.exchange.order.slot;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;

class OrderSlotLaneExecutorTest {

    @Test
    void runsTwoIndependentFixedLanesOnTheirOwnQueues() throws Exception {
        AtomicReference<Thread> firstInsert = new AtomicReference<>();
        AtomicReference<Thread> firstUpdate = new AtomicReference<>();
        AtomicReference<Thread> secondInsert = new AtomicReference<>();
        AtomicReference<Thread> secondUpdate = new AtomicReference<>();
        CountDownLatch insertEntered = new CountDownLatch(1);
        CountDownLatch releaseInsert = new CountDownLatch(1);
        CountDownLatch updateDone = new CountDownLatch(1);
        CountDownLatch bothLoopsDone = new CountDownLatch(2);
        try (OrderSlotLaneExecutor lanes = new OrderSlotLaneExecutor(37)) {
            assertThat(lanes.insertTiming().executions()).isZero();
            assertThat(lanes.updateTiming().executions()).isZero();
            lanes.start(
                    () -> {
                        firstInsert.set(Thread.currentThread());
                        lanes.runInsertBatch(() -> {
                            insertEntered.countDown();
                            awaitOrFail(releaseInsert);
                        });
                        lanes.runInsertBatch(() -> secondInsert.set(Thread.currentThread()));
                        bothLoopsDone.countDown();
                    },
                    () -> {
                        firstUpdate.set(Thread.currentThread());
                        lanes.runUpdateBatch(() -> firstUpdate.set(Thread.currentThread()));
                        lanes.runUpdateBatch(() -> secondUpdate.set(Thread.currentThread()));
                        updateDone.countDown();
                        bothLoopsDone.countDown();
                    });

            assertThat(insertEntered.await(5L, TimeUnit.SECONDS)).isTrue();
            // insert 正被批次任务阻塞时，update 仍可独立完成两批，不等待 insert 的批次屏障。
            assertThat(updateDone.await(5L, TimeUnit.SECONDS)).isTrue();
            assertThat(lanes.insertTiming().executions()).isZero();
            assertThat(lanes.updateTiming().executions()).isEqualTo(2L);
            releaseInsert.countDown();
            assertThat(bothLoopsDone.await(5L, TimeUnit.SECONDS)).isTrue();

            assertThat(firstInsert.get().getName()).isEqualTo("order-slot-37-insert");
            assertThat(firstUpdate.get().getName()).isEqualTo("order-slot-37-update");
            assertThat(firstInsert.get()).isNotSameAs(firstUpdate.get());
            assertThat(secondInsert.get()).isSameAs(firstInsert.get());
            assertThat(secondUpdate.get()).isSameAs(firstUpdate.get());
            assertThat(firstInsert.get().isDaemon()).isTrue();
            assertThat(firstUpdate.get().isDaemon()).isTrue();

            assertThat(lanes.insertTiming().executions()).isEqualTo(2L);
            assertThat(lanes.updateTiming().executions()).isEqualTo(2L);
            for (OrderSlotLaneExecutor.LaneTimingSnapshot timing
                    : new OrderSlotLaneExecutor.LaneTimingSnapshot[] {
                            lanes.insertTiming(), lanes.updateTiming() }) {
                assertThat(timing.totalNanos()).isPositive();
                assertThat(timing.maxNanos())
                        .isPositive()
                        .isLessThanOrEqualTo(timing.totalNanos());
                assertThat(timing.totalMs()).isPositive();
                assertThat(timing.avgMs()).isEqualTo(timing.totalMs() / 2.0);
            }
        }
    }

    @Test
    void recordsFailedBatchTimingAndKeepsFixedLaneThread() throws Exception {
        AtomicReference<Thread> failedThread = new AtomicReference<>();
        AtomicReference<Thread> nextThread = new AtomicReference<>();
        AtomicReference<Throwable> observed = new AtomicReference<>();
        CountDownLatch done = new CountDownLatch(1);
        try (OrderSlotLaneExecutor lanes = new OrderSlotLaneExecutor(38)) {
            lanes.start(
                    () -> lanes.runInsertBatch(() -> { }),
                    () -> {
                        failedThread.set(Thread.currentThread());
                        try {
                            lanes.runUpdateBatch(() -> {
                                throw new IllegalStateException("update failed");
                            });
                        } catch (IllegalStateException e) {
                            observed.set(e);
                        }
                        lanes.runUpdateBatch(() -> nextThread.set(Thread.currentThread()));
                        done.countDown();
                    });
            assertThat(done.await(5L, TimeUnit.SECONDS)).isTrue();
            assertThat(observed.get())
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessage("update failed");
            assertThat(nextThread.get()).isSameAs(failedThread.get());
            assertThat(lanes.updateTiming().executions()).isEqualTo(2L);
            assertThat(lanes.updateTiming().totalNanos()).isPositive();
            assertThat(lanes.insertTiming().executions()).isEqualTo(1L);
            assertThat(lanes.insertTiming().totalNanos()).isPositive();
        }
    }

    private static void awaitOrFail(CountDownLatch latch) {
        try {
            assertThat(latch.await(5L, TimeUnit.SECONDS)).isTrue();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new AssertionError(e);
        }
    }
}
