package com.exchange.wal;

import com.exchange.wal.metrics.QueueMetrics;
import com.exchange.wal.metrics.QueueMetricsRegistry;
import com.lmax.disruptor.AlertException;
import com.lmax.disruptor.InsufficientCapacityException;
import com.lmax.disruptor.RingBuffer;
import com.lmax.disruptor.Sequence;
import com.lmax.disruptor.SequenceBarrier;
import com.lmax.disruptor.Sequencer;
import com.lmax.disruptor.TimeoutException;
import java.util.List;

/**
 * 单个 WAL Slot 的待写消息批次 RingBuffer（SPSC）。
 *
 * <p>WAL kind consumer 负责路由、为每个批次记录分配一个序列号、把完整
 * {@link WalBatchRecord}（含 {@code sequence/recordCount/records/typeSource/slotSource}）
 * 作为单个 Ring 事件发布并分发到下游 Slot 队列；对应的 Slot writer 线程只消费 Ring 中的
 * 批次记录并调用
 * {@link MessageWalWriter#appendBatch(WalBatchRecord)} 按批落盘。Ring 容量必须是 2 的幂
 * （Disruptor 约束）。</p>
 */
public final class WalSlotRing implements QueueMetrics, AutoCloseable {

    private final String name;
    private final RingBuffer<SlotEvent> ring;
    private final WalSlotWaitStrategy waitStrategy;
    private final SequenceBarrier consumerBarrier;
    private final Sequence consumerSequence = new Sequence(Sequencer.INITIAL_CURSOR_VALUE);
    private final Object spaceMonitor = new Object();
    private volatile boolean closed;

    public WalSlotRing(String name, int capacity) {
        if (name == null || name.isBlank()) {
            throw new IllegalArgumentException("ring name must not be blank");
        }
        if (capacity < 2 || (capacity & (capacity - 1)) != 0) {
            throw new IllegalArgumentException(
                    "ring capacity must be a power of 2 and >= 2: " + capacity);
        }
        this.name = name;
        this.waitStrategy = new WalSlotWaitStrategy();
        this.ring = RingBuffer.createSingleProducer(SlotEvent::new, capacity, waitStrategy);
        this.ring.addGatingSequences(consumerSequence);
        this.consumerBarrier = ring.newBarrier();
        QueueMetricsRegistry.register(this);
    }

    /**
     * 非阻塞发布单条消息（等价于只含一条记录的批量发布）；Ring 满时返回 {@code false}，
     * 调用方负责重试/背压。
     *
     * @param walSequence 该单记录批次在对应 Order/Account WAL 队列中的批次序列号
     */
    public boolean tryPublish(long walSequence, byte[] payload) {
        if (payload == null) {
            throw new IllegalArgumentException("payload must not be null");
        }
        return tryPublishBatch(walSequence, List.of(payload));
    }

    /**
     * 兼容旧调用：按批次 {@code sequence} + payload 列表构造单条/多条批次记录后发布。
     * 生产调用应使用 {@link #tryPublishBatch(WalBatchRecord)} 并显式给出 typeSource/slotSource。
     * 本便捷入口固定使用 {@code typeSource=ORDER_INSERT}、{@code slotSource=0}。
     */
    public boolean tryPublishBatch(long batchSequence, List<byte[]> payloads) {
        return tryPublishBatch(WalBatchRecord.of(
                batchSequence, 0, WalBatchRecord.TypeSource.ORDER_INSERT, payloads));
    }

    /**
     * 非阻塞发布一个批次记录（{@link WalBatchRecord}）；Ring 满时返回 {@code false}，调用方
     * 负责重试/背压。
     *
     * <p>发布后调用方不得再修改批次对象内的 payload 引用；writer 消费完事件后会清空 Ring
     * 中持有的批次引用。</p>
     *
     * @param batch 包含首尾序列号、记录总数、记录列表、typeSource、slotSource 的批次记录
     */
    public boolean tryPublishBatch(WalBatchRecord batch) {
        if (closed) {
            return false;
        }
        if (batch == null) {
            throw new IllegalArgumentException("batch must not be null");
        }
        long sequence;
        try {
            sequence = ring.tryNext();
        } catch (InsufficientCapacityException e) {
            return false;
        }
        SlotEvent event = ring.get(sequence);
        event.batch = batch;
        ring.publish(sequence);
        return true;
    }

    public long publishedCursor() {
        return ring.getCursor();
    }

    public long consumedSequence() {
        return consumerSequence.get();
    }

    public byte[] payloadAt(long sequence) {
        SlotEvent event = ring.get(sequence);
        return event.batch == null ? null : event.batch.records().get(0);
    }

    /** 读取 Ring 批次事件的批次序列号（一个批次一个号）。 */
    public long walSequenceAt(long sequence) {
        WalBatchRecord batch = ring.get(sequence).batch;
        return batch == null ? 0L : batch.sequence();
    }

    /** 读取 Ring 批次事件携带的全部原始业务消息，已消费清空后返回 null。 */
    public List<byte[]> payloadsAt(long sequence) {
        WalBatchRecord batch = ring.get(sequence).batch;
        return batch == null ? null : batch.records();
    }

    /** Ring 批次事件包含的记录数，已消费清空后返回 0。 */
    public int recordCountAt(long sequence) {
        WalBatchRecord batch = ring.get(sequence).batch;
        return batch == null ? 0 : batch.recordCount();
    }

    /** 读取 Ring 批次事件携带的完整批次记录，已消费清空后返回 null。 */
    public WalBatchRecord batchAt(long sequence) {
        return ring.get(sequence).batch;
    }

    /** 读取 Ring 批次事件的 typeSource，已消费清空后返回 null。 */
    public WalBatchRecord.TypeSource typeSourceAt(long sequence) {
        WalBatchRecord batch = ring.get(sequence).batch;
        return batch == null ? null : batch.typeSource();
    }

    /** 读取 Ring 批次事件的 slotSource，已消费清空后返回 -1。 */
    public int slotSourceAt(long sequence) {
        WalBatchRecord batch = ring.get(sequence).batch;
        return batch == null ? -1 : batch.slotSource();
    }

    /**
     * 更新消费进度并唤醒因 Ring 满而重试的生产者。被消费的事件会同步清空 payload 引用，
     * 避免 Ring 长期持有已落盘消息的字节数组。
     */
    public void advance(long sequence) {
        long previous = consumerSequence.get();
        if (sequence > previous) {
            for (long s = previous + 1L; s <= sequence; s++) {
                SlotEvent event = ring.get(s);
                WalBatchRecord batch = event.batch;
                event.batch = null;
                if (batch != null) {
                    // 切片形态批次：writer 已落盘，释放 writer 侧读取引用（分发侧引用稍后释放）。
                    batch.release();
                }
            }
        }
        consumerSequence.set(sequence);
        synchronized (spaceMonitor) {
            spaceMonitor.notifyAll();
        }
    }

    /**
     * 等待 Ring 中指定 sequence 可消费；由 Slot writer 调用，经 {@link SequenceBarrier}
     * 和 {@link WalSlotWaitStrategy} 休眠，新消息 publish 时自动唤醒。
     *
     * @param sequence 要等待到可消费的 Ring 序列号
     * @param timeoutNanos 超时纳秒；{@link Long#MAX_VALUE} 表示无限等待
     */
    public long awaitAvailable(long sequence, long timeoutNanos)
            throws AlertException, InterruptedException, TimeoutException {
        waitStrategy.timeoutNanos(timeoutNanos);
        return consumerBarrier.waitFor(sequence);
    }

    /**
     * 等待 Ring 至少出现一个空槽；由 producer 在 {@link #tryPublish} 返回 false 后调用。
     * 超时后直接返回，调用方应重新 tryPublish 并检查运行状态。
     */
    public void awaitSpace(long timeoutNanos) {
        long deadlineNanos = System.nanoTime() + timeoutNanos;
        boolean interrupted = false;
        synchronized (spaceMonitor) {
            while (!ring.hasAvailableCapacity(1)) {
                long remainingNanos = deadlineNanos - System.nanoTime();
                if (remainingNanos <= 0L) {
                    break;
                }
                try {
                    spaceMonitor.wait(
                            remainingNanos / 1_000_000L,
                            (int) (remainingNanos % 1_000_000L));
                } catch (InterruptedException e) {
                    interrupted = true;
                }
            }
        }
        if (interrupted) {
            Thread.currentThread().interrupt();
        }
    }

    /** 唤醒等待中的 writer（关闭时使用），通过 SequenceBarrier alert 实现。 */
    public void wakeConsumer() {
        consumerBarrier.alert();
    }

    public void clearConsumerAlert() {
        consumerBarrier.clearAlert();
    }

    public boolean isClosed() {
        return closed;
    }

    @Override
    public String name() {
        return name;
    }

    @Override
    public long size() {
        long pending = ring.getCursor() - consumerSequence.get();
        return Math.max(0L, Math.min(pending, ring.getBufferSize()));
    }

    @Override
    public int capacity() {
        return ring.getBufferSize();
    }

    @Override
    public void close() {
        if (closed) {
            return;
        }
        closed = true;
        consumerBarrier.alert();
        synchronized (spaceMonitor) {
            spaceMonitor.notifyAll();
        }
        QueueMetricsRegistry.unregister(name);
    }

    private static final class SlotEvent {
        private WalBatchRecord batch;
    }
}
