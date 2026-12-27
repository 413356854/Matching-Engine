package com.exchange.history;

import com.exchange.common.history.TradeHistoryRecord;
import com.exchange.common.history.TradeHistoryRecordPool;
import com.exchange.common.rpc.TradeHistoryBatchCodec;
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
 * history 模块的撮合成交历史消费者：订阅每个 Order Slot 的
 * {@code order-slot-N-trade-aeron}（默认 Stream 1400+N），解码
 * {@link TradeHistoryBatchCodec} 批次后写入 {@code mf_trade}。
 *
 * <p>单个线程轮询全部 Slot 的订阅；每条消息都经 {@link FragmentAssembler} 重组分片。
 * 压测时注入 {@link TradeHistoryWriter#NOOP} 仍然消费（排空队列），只是不写 QuestDB。</p>
 */
public final class TradeHistoryConsumer implements AutoCloseable {

    private static final Logger LOG = System.getLogger(TradeHistoryConsumer.class.getName());
    private static final int POLL_FRAGMENTS = 256;

    private final Subscription[] subscriptions;
    private final FragmentAssembler[] assemblers;
    private final TradeHistoryWriter writer;
    /** 单线程消费（history-trade-consumer）：启动预建记录池，按批复用记录实例。 */
    private final TradeHistoryRecordPool recordPool =
            new TradeHistoryRecordPool(TradeHistoryBatchCodec.MAX_RECORDS);
    private final List<TradeHistoryRecord> batchRecords =
            new ArrayList<>(TradeHistoryBatchCodec.MAX_RECORDS);
    private final Thread thread;
    private final AtomicLong batches = new AtomicLong();
    private final AtomicLong records = new AtomicLong();
    private final AtomicLong decodeErrors = new AtomicLong();
    private volatile boolean running = true;

    public TradeHistoryConsumer(
            Aeron aeron, String channel, int[] streamIds, TradeHistoryWriter writer) {
        if (aeron == null) {
            throw new IllegalArgumentException("aeron must not be null");
        }
        if (channel == null || channel.isBlank()) {
            throw new IllegalArgumentException("channel must not be blank");
        }
        if (streamIds == null || streamIds.length == 0) {
            throw new IllegalArgumentException("streamIds must not be empty");
        }
        if (writer == null) {
            throw new IllegalArgumentException("writer must not be null");
        }
        this.writer = writer;
        this.subscriptions = new Subscription[streamIds.length];
        this.assemblers = new FragmentAssembler[streamIds.length];
        try {
            for (int slot = 0; slot < streamIds.length; slot++) {
                final int expectedSlot = slot;
                subscriptions[slot] = aeron.addSubscription(channel, streamIds[slot]);
                assemblers[slot] = new FragmentAssembler(
                        (buffer, offset, length, header) ->
                                onBatch(expectedSlot, buffer, offset, length));
            }
        } catch (RuntimeException e) {
            closeSubscriptions();
            throw e;
        }
        this.thread = new Thread(this::run, "history-trade-consumer");
        this.thread.setDaemon(true);
    }

    public void start() {
        thread.start();
    }

    private void run() {
        IdleStrategy idle = AeronIdleStrategies.create();
        while (running) {
            int fragments = 0;
            for (int slot = 0; slot < subscriptions.length && running; slot++) {
                try {
                    fragments += subscriptions[slot].poll(assemblers[slot], POLL_FRAGMENTS);
                } catch (RuntimeException e) {
                    if (running) {
                        decodeErrors.incrementAndGet();
                        LOG.log(Level.ERROR, "history trade consumer poll failed: slot={0}",
                                slot, e);
                    }
                    break;
                }
            }
            idle.idle(fragments);
        }
    }

    private void onBatch(int expectedSlot, DirectBuffer buffer, int offset, int length) {
        if (length <= 0) {
            return;
        }
        byte[] payload = new byte[length];
        buffer.getBytes(offset, payload);
        int slot;
        try {
            slot = TradeHistoryBatchCodec.decodeInto(payload, batchRecords, recordPool);
        } catch (RuntimeException e) {
            batchRecords.clear();
            recordPool.reset();
            decodeErrors.incrementAndGet();
            LOG.log(Level.ERROR, "history trade consumer: invalid batch on slot {0}",
                    expectedSlot, e);
            return;
        }
        try {
            if (slot != expectedSlot) {
                decodeErrors.incrementAndGet();
                LOG.log(Level.WARNING,
                        "history trade consumer: batch slot mismatch expected={0} actual={1}",
                        expectedSlot, slot);
                return;
            }
            writer.write(batchRecords);
            batches.incrementAndGet();
            records.addAndGet(batchRecords.size());
        } catch (RuntimeException e) {
            decodeErrors.incrementAndGet();
            LOG.log(Level.ERROR, "history trade consumer: writer failed on slot {0}",
                    expectedSlot, e);
        } finally {
            // writer 必须在返回前消费完列表（见 TradeHistoryWriter 约定），此处整批归还池。
            batchRecords.clear();
            recordPool.reset();
        }
    }

    /** 已从 Aeron 批次收到并交给 writer 的成交记录数。 */
    public long recordsReceived() {
        return records.get();
    }

    public long batchesReceived() {
        return batches.get();
    }

    public long decodeErrors() {
        return decodeErrors.get();
    }

    /** 供历史服务 /trade-history 观测消费进度。 */
    public String statusJson() {
        return "{\"batches\":" + batches.get()
                + ",\"records\":" + records.get()
                + ",\"decodeErrors\":" + decodeErrors.get() + "}";
    }

    private void closeSubscriptions() {
        for (Subscription subscription : subscriptions) {
            if (subscription == null) {
                continue;
            }
            try {
                subscription.close();
            } catch (RuntimeException ignored) {
                // best effort
            }
        }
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
        closeSubscriptions();
    }
}
