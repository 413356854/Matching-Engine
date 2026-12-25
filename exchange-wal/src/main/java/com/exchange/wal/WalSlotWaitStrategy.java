package com.exchange.wal;

import com.lmax.disruptor.AlertException;
import com.lmax.disruptor.Sequence;
import com.lmax.disruptor.SequenceBarrier;
import com.lmax.disruptor.TimeoutException;
import com.lmax.disruptor.WaitStrategy;

/**
 * WAL Slot Ring 的等待策略：由 {@link WalSlotRing} 在每次等待前指定本次超时时间。
 *
 * <p>没有待提交记录时传入 {@link Long#MAX_VALUE}，writer 无限休眠，直到
 * {@code RingBuffer.publish} 通过 {@link #signalAllWhenBlocking()} 唤醒或 barrier alert；
 * 有待提交记录时传入距离 force 截止时间的剩余纳秒，超时抛出
 * {@link TimeoutException} 让 writer 重新检查 force。</p>
 */
final class WalSlotWaitStrategy implements WaitStrategy {

    private final Object mutex = new Object();
    private long timeoutNanos = Long.MAX_VALUE;

    void timeoutNanos(long timeoutNanos) {
        this.timeoutNanos = timeoutNanos;
    }

    @Override
    public long waitFor(
            long sequence,
            Sequence cursor,
            Sequence dependentSequence,
            SequenceBarrier barrier)
            throws AlertException, InterruptedException, TimeoutException {
        long availableSequence = dependentSequence.get();
        if (availableSequence >= sequence) {
            return availableSequence;
        }
        long timeout = timeoutNanos;
        long deadlineNanos = timeout == Long.MAX_VALUE ? Long.MAX_VALUE : System.nanoTime() + timeout;
        synchronized (mutex) {
            while ((availableSequence = dependentSequence.get()) < sequence) {
                barrier.checkAlert();
                if (timeout == Long.MAX_VALUE) {
                    mutex.wait();
                    continue;
                }
                long remainingNanos = deadlineNanos - System.nanoTime();
                if (remainingNanos <= 0L) {
                    throw TimeoutException.INSTANCE;
                }
                mutex.wait(
                        remainingNanos / 1_000_000L,
                        (int) (remainingNanos % 1_000_000L));
            }
        }
        return availableSequence;
    }

    @Override
    public void signalAllWhenBlocking() {
        synchronized (mutex) {
            mutex.notifyAll();
        }
    }
}
