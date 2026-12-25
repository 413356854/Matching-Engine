package com.exchange.wal.aeron;

import com.exchange.wal.MessageWalKind;
import com.exchange.wal.MessageWalWriter;
import com.exchange.wal.WalBatchRecord;
import com.exchange.wal.WalSlotRing;
import com.lmax.disruptor.AlertException;
import com.lmax.disruptor.TimeoutException;
import java.lang.System.Logger;
import java.lang.System.Logger.Level;
import java.util.concurrent.atomic.AtomicLong;

/**
 * 单个 Slot 的 WAL writer 线程（原 force 线程改造）。
 *
 * <p>只负责从 {@link WalSlotRing} 取出当前全部待消费的 {@link WalBatchRecord}，把整个批次
 * 记录作为一个 WAL 文件帧 append 到 WAL 文件（批次级 sequence/recordCount/records/
 * typeSource/slotSource 随 Ring 事件传入），不再向下游分发。是否执行 force 只由
 * {@link MessageWalWriter#forceIfDue(long)} 判断：待提交记录达到
 * {@link MessageWalWriter#FORCE_BATCH_RECORDS} 条，或首条待提交记录等待达到配置间隔时执行
 * force。没有消息时通过 Ring 的 {@code SequenceBarrier} 等待策略休眠，新消息 publish 时
 * 自动唤醒本线程；有待提交记录时休眠到最近一次 force 到期时间。</p>
 */
final class WalSlotWorker implements Runnable, AutoCloseable {

    private static final Logger LOG = System.getLogger(WalSlotWorker.class.getName());
    private final WalSlotRing ring;
    private final MessageWalWriter writer;
    private final long forceIntervalNanos;
    private final AtomicLong persisted = new AtomicLong();
    private final AtomicLong errors = new AtomicLong();
    private final Thread thread;
    private volatile boolean running = true;
    private volatile boolean started;

    WalSlotWorker(
            MessageWalKind kind,
            int slot,
            WalSlotRing ring,
            MessageWalWriter writer,
            long forceIntervalNanos) {
        this.ring = ring;
        this.writer = writer;
        this.forceIntervalNanos = forceIntervalNanos;
        this.thread = new Thread(this, "wal-" + kind.directoryName() + "-slot-" + slot + "-writer");
        this.thread.setDaemon(true);
    }

    void start() {
        if (started) {
            throw new IllegalStateException("slot writer already started: " + thread.getName());
        }
        started = true;
        thread.start();
    }

    @Override
    public void run() {
        while (true) {
            try {
                long consumed = ring.consumedSequence();
                long published = ring.publishedCursor();
                if (published > consumed) {
                    // 取当前 Ring 中全部可消费消息；Ring 的 gating 序列保证该差值不超过容量。
                    int count = Math.toIntExact(published - consumed);
                    processBatch(consumed, count);
                    writer.forceIfDue(forceIntervalNanos);
                    continue;
                }
                if (!running) {
                    return;
                }

                writer.forceIfDue(forceIntervalNanos);
                long waitNanos = writer.nanosUntilForce(forceIntervalNanos);
                if (waitNanos == 0L) {
                    continue;
                }
                ring.awaitAvailable(consumed + 1L, waitNanos);
            } catch (TimeoutException e) {
                // force 截止时间到达，回到循环重新检查 force 与运行状态
            } catch (AlertException e) {
                if (!running || ring.isClosed()) {
                    return;
                }
                ring.clearConsumerAlert();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            } catch (RuntimeException e) {
                errors.incrementAndGet();
                LOG.log(Level.ERROR, "WAL slot writer failed: " + thread.getName(), e);
                return;
            }
        }
    }

    private void processBatch(long consumed, int count) {
        long lastRingSequence = consumed;
        for (int i = 1; i <= count; i++) {
            long ringSequence = consumed + i;
            WalBatchRecord batch = ring.batchAt(ringSequence);
            if (batch == null) {
                throw new IllegalStateException(
                        "WAL slot Ring event has no batch record, sequence=" + ringSequence);
            }
            // 当前 order/account WAL 由本节点写入本地文件；后期对写入 WAL 文件作双节点部署防灾。
            // 整个批次作为一个 WAL 文件帧落盘，批次内记录顺序与下游分发的记录顺序一致。
            writer.appendBatch(batch);
            persisted.addAndGet(batch.recordCount());
            lastRingSequence = ringSequence;
        }
        ring.advance(lastRingSequence);
    }

    long persistedCount() {
        return persisted.get();
    }

    long errorCount() {
        return errors.get();
    }

    @Override
    public void close() {
        running = false;
        ring.wakeConsumer();
        if (!started || Thread.currentThread() == thread) {
            return;
        }
        try {
            thread.join();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
