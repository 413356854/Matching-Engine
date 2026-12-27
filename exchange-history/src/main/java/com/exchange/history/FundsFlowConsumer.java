package com.exchange.history;

import com.exchange.common.history.FundsFlowRecord;
import com.exchange.common.history.FundsFlowRecordPool;
import com.exchange.common.rpc.FundsFlowBatchCodec;
import com.exchange.transport.aeron.AeronIdleStrategies;
import io.aeron.Aeron;
import io.aeron.FragmentAssembler;
import io.aeron.Subscription;
import java.lang.System.Logger;
import java.lang.System.Logger.Level;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicLong;
import org.agrona.DirectBuffer;
import org.agrona.concurrent.IdleStrategy;

/**
 * history 模块的账户资金流水消费者：订阅 {@code account-funds-flow-aeron}（默认 Stream 1600），
 * 解码 {@link FundsFlowBatchCodec} 批次后写入 {@code mf_funds_flow}。
 *
 * <p>只用于只排空模式（压测或 {@code history.enabled=false}）：仍消费队列防止 Account Slot
 * 背压，Writer 为 {@link FundsFlowWriter#NOOP} 时不写 QuestDB。写 QuestDB 模式下由
 * {@link ArchiveReplayConsumer} 经 Archive 回放消费并推进 checkpoint。</p>
 */
public final class FundsFlowConsumer implements AutoCloseable {

    private static final Logger LOG = System.getLogger(FundsFlowConsumer.class.getName());
    private static final int POLL_FRAGMENTS = 256;

    private final Subscription subscription;
    private final FragmentAssembler assembler;
    private final FundsFlowWriter writer;
    /** 单线程消费（history-funds-flow-consumer）：启动预建记录池，按批复用记录实例。 */
    private final FundsFlowRecordPool recordPool =
            new FundsFlowRecordPool(FundsFlowBatchCodec.MAX_RECORDS);
    private final List<FundsFlowRecord> batchRecords =
            new ArrayList<>(FundsFlowBatchCodec.MAX_RECORDS);
    /** payload 复用缓冲（单帧最大 69,014 B）；超长异常帧时按需扩容。 */
    private byte[] payloadBuffer = new byte[FundsFlowBatchCodec.MAX_ENVELOPE_LENGTH];
    private final Thread thread;
    private final AtomicLong batches = new AtomicLong();
    private final AtomicLong records = new AtomicLong();
    private final AtomicLong decodeErrors = new AtomicLong();
    private final AtomicLong lastSlot = new AtomicLong(-1L);
    private volatile boolean running = true;

    public FundsFlowConsumer(
            Aeron aeron, String channel, int streamId, FundsFlowWriter writer) {
        if (aeron == null) {
            throw new IllegalArgumentException("aeron must not be null");
        }
        if (channel == null || channel.isBlank()) {
            throw new IllegalArgumentException("channel must not be blank");
        }
        if (streamId <= 0) {
            throw new IllegalArgumentException("streamId must be > 0: " + streamId);
        }
        if (writer == null) {
            throw new IllegalArgumentException("writer must not be null");
        }
        this.writer = writer;
        this.subscription = aeron.addSubscription(channel, streamId);
        this.assembler = new FragmentAssembler(
                (buffer, offset, length, header) -> onBatch(buffer, offset, length));
        this.thread = new Thread(this::run, "history-funds-flow-consumer");
        this.thread.setDaemon(true);
    }

    public void start() {
        thread.start();
    }

    private void run() {
        IdleStrategy idle = AeronIdleStrategies.create();
        while (running) {
            int fragments = 0;
            try {
                fragments = subscription.poll(assembler, POLL_FRAGMENTS);
            } catch (RuntimeException e) {
                if (running) {
                    decodeErrors.incrementAndGet();
                    LOG.log(Level.ERROR, "history funds-flow consumer poll failed", e);
                }
            }
            idle.idle(fragments);
        }
    }

    private void onBatch(DirectBuffer buffer, int offset, int length) {
        if (length <= 0) {
            return;
        }
        if (length > payloadBuffer.length) {
            payloadBuffer = new byte[length];
        }
        buffer.getBytes(offset, payloadBuffer, 0, length);
        int slot;
        try {
            slot = FundsFlowBatchCodec.decodeInto(
                    payloadBuffer, length, batchRecords, recordPool);
        } catch (RuntimeException e) {
            batchRecords.clear();
            recordPool.reset();
            decodeErrors.incrementAndGet();
            LOG.log(Level.ERROR, "history funds-flow consumer: invalid batch", e);
            return;
        }
        try {
            writer.write(batchRecords);
            lastSlot.set(slot);
            batches.incrementAndGet();
            records.addAndGet(batchRecords.size());
        } catch (RuntimeException e) {
            decodeErrors.incrementAndGet();
            LOG.log(Level.ERROR, "history funds-flow consumer: writer failed on slot {0}",
                    slot, e);
            return;
        } finally {
            // writer 必须在返回前消费完列表（见 FundsFlowWriter 约定），此处整批归还池。
            batchRecords.clear();
            recordPool.reset();
        }
    }

    /** 已从 Aeron 批次收到并交给 writer 的资金流水行数。 */
    public long recordsReceived() {
        return records.get();
    }

    public long batchesReceived() {
        return batches.get();
    }

    public long decodeErrors() {
        return decodeErrors.get();
    }

    /** 供历史服务 /funds-flow 观测消费进度。 */
    public String statusJson() {
        return "{\"batches\":" + batches.get()
                + ",\"records\":" + records.get()
                + ",\"decodeErrors\":" + decodeErrors.get()
                + ",\"lastSlot\":" + lastSlot.get() + "}";
    }

    @Override
    public void close() {
        if (!running) {
            return;
        }
        running = false;
        try {
            thread.join(3_000L);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        try {
            subscription.close();
        } catch (RuntimeException ignored) {
            // best effort
        }
    }
}
